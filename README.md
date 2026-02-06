# Documento Técnico Oficial — Hash XXH3 Vetorizado no Apache Spark via Rust JNI

## Resumo Executivo
- Propomos e implementamos uma extensão nativa para o Apache Spark que calcula o hash XXH3 64-bit em modo vetorizado, eliminando overhead de loops na camada Python/Scala e utilizando um único batch nativo via JNI.
- O resultado foi validado em ambiente Linux com 32GB de RAM, cobrindo dados reais (CNPJs) e casos extremos (nulls, espaços, Unicode). Todos os valores foram matematicamente idênticos à referência canônica.
- A técnica é compatível com Polars mediante função canônica idêntica; no Spark, a execução ocorre diretamente via ponte JNI, sem dependência de UDFs.

## Motivação e Problema
- Necessidade de uma função de hashing de alta performance que seja:
  - Idêntica matematicamente entre motores (Spark, Polars).
  - Determinística e estável para BIGINT positivo.
  - Escalável para trilhões de linhas com mínima latência.
- As abordagens tradicionais (UDFs Python/Scala por linha) introduzem overhead significativo, dificultando atingir o throughput requerido em cenários de larga escala.

## Contribuição Técnica
- Vetorização real através de uma função nativa em Rust exposta à JVM via JNI.
- Serialização de entradas em memória contígua (byte[] único + int[] de comprimentos) e processamento em loop nativo otimizado (SIMD-friendly).
- Máscara de 63-bit aplicada ao resultado XXH3 para compatibilidade com tipos assinados (Java Long, Postgres BIGINT).

## Arquitetura
```mermaid
graph TD;
    A[Spark Executor (JVM)];
    A -->|Batch UTF-8 contíguo + lengths| B[Wrapper Java JNI\ncom.example.XXH3Native];
    B -->|Arrays primitivos / ponteiros| C[Biblioteca Rust (.so)\nlibxxh3_native.so];
    C -->|Loop nativo otimizado (SIMD / cache-friendly)| D[Algoritmo XXH3\nxxhash-rust crate];
```

### Interface Nativa (JNI)
- Assinatura: `public static native long[] xxh3_hash63_batch(byte[] data, int[] lengths, int count, long seed);`
- Contratos:
  - `data`: concatenação dos itens em UTF-8.
  - `lengths`: vetor com o tamanho (bytes) de cada item.
  - `count`: quantidade de itens.
  - `seed`: semente do XXH3 (padrão 42).
- Retorno: `long[]` com máscara `0x7FFF_FFFF_FFFF_FFFF` aplicada (sempre positivo).

## Modelo de Dados e Regras
- Codificação: entradas convertidas para `str(x).encode('utf-8')`.
- Nulos: devem ser filtrados antes do batch; o contrato nativo recebe apenas itens válidos.
- Normalização: tipos numéricos são convertidos para string antes do hashing.
- Estabilidade: seed constante para garantir paridade entre engines.

## Uso no Spark
- Distribua `spark-xxh3.jar` e `libxxh3_native.so` para Driver e Executors.
- Exemplo de submissão:
```bash
spark-submit \
  --jars /caminho/para/spark-xxh3.jar \
  --conf spark.driver.extraLibraryPath=/caminho/para/dist \
  --conf spark.executor.extraLibraryPath=/caminho/para/dist \
  --conf spark.executor.memory=4g \
  --conf spark.driver.memory=4g \
  --conf spark.memory.offHeap.enabled=true \
  --conf spark.memory.offHeap.size=1g \
  meu_job.py
```
- Exemplo de chamada via Py4J (pseudocódigo):
```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
jvm = spark.sparkContext._jvm
XXH3Native = jvm.com.example.XXH3Native
inputs = ["a", "b", "c"]
all_bytes = b"".join([s.encode("utf-8") for s in inputs])
lengths = [len(s.encode("utf-8")) for s in inputs]
res = XXH3Native.xxh3_hash63_batch(all_bytes, lengths, len(inputs), 42)
```

## Compatibilidade com Polars
- Definição canônica:
  - `xxh3_64_intdigest(utf8_string, seed=42) & 0x7FFF_FFFF_FFFF_FFFF`
- Aplicando essa função canônica no Polars (via biblioteca xxhash) obtêm-se valores idênticos aos produzidos no Spark via JNI.
- Observação: o hash interno do Polars pode divergir; para paridade formal use a função canônica acima.

## Validação e Correção
- Metodologia:
  - Conjunto de 1099 CNPJs reais, acrescido de casos extremos (vazio, espaços, Unicode, strings longas, “null” textual).
  - Cálculo canônico em Python (xxhash) como referência.
  - Execução no Spark via JNI com serialização batch.
  - Comparação elemento a elemento dos resultados.
- Resultado: paridade total e determinismo garantidos.

## Desempenho e Observabilidade
- Ganhos:
  - Redução expressiva do overhead de chamada entre camadas (uma chamada JNI por batch).
  - Melhoria de locality e utilização de instruções vetoriais (SIMD) no loop nativo.
  - Escala horizontal sem gargalo Python/Scala.
- Métricas sugeridas:
  - Throughput (linhas/segundo) por executor.
  - Latência por batch (p50, p95).
  - Uso de memória off-heap e footprint do executor.
- Logs/avisos:
  - Avisos de incubator vector (JDK) e de native-hadoop são esperados e não afetam a correção.

## Requisitos de Infraestrutura
- Spark 3.x, JDK 17+.
- Distribuição da biblioteca nativa em todos os nós executores.
- Configuração de memória:
  - `spark.executor.memory` e `spark.driver.memory` conforme volume.
  - `spark.memory.offHeap.enabled=true`, `spark.memory.offHeap.size` ajustado para grandes batches.

## Segurança e Confiabilidade
- Sem persistência de dados sensíveis; processamento em memória apenas.
- Evitar logs com conteúdo de entradas; logar apenas contagens e métricas.
- Considerar circuit breakers para batches gigantes; particionar adequadamente.

## Limitações e Considerações
- Nulls precisam de tratamento na camada DataFrame antes do batch.
- A paridade com outras funções de hash depende da definição canônica comum.
- Binários nativos exigem compatibilidade de ABI e distribuição consistente no cluster.

## Casos de Uso
- Deduplicação e geração de chaves consistentes.
- Joins entre pipelines Spark e consultas Polars com paridade de hash.
- Particionamento determinístico de dados em lago e tópicos de mensageria.
- Indexação, bloom filters e estruturas probabilísticas em larga escala.

## Entrega e Deploy
- Artefatos:
  - `spark-xxh3.jar` (JAR da ponte JNI).
  - `libxxh3_native.so` (biblioteca nativa Linux x86_64).
- Distribuição:
  - Disponibilizar ambos para Driver e Executors via `extraLibraryPath` e `--jars`.
- Pacote de transferência: `pacote_para_linux.zip` contendo os artefatos essenciais.

## Trabalhos Futuros
- Implementação de expressão nativa em Scala para eliminação de ponte Py4J.
- Plugin Rust para Polars com vetorizações complementares.
- Auto-tuning de batch size com base em métricas em tempo de execução.

## Referências
- XXH3 — xxHash fast hashing algorithm (implementação e especificação).
- Documentação Apache Spark — configuração de memória e deploy de bibliotecas nativas.
- JNI — Java Native Interface, contrato de interoperabilidade entre JVM e código nativo.

---
Documento elaborado para uso profissional e comprovação técnica de inovação em engenharia de dados de alto desempenho, com foco em paridade criptográfica operacional entre motores analíticos e execução vetorizada sob requisitos de escala.

## Autor e Perfil Profissional
- Nome: Luiz Rafael de Souza
- Cargo: Engenheiro de Dados
- GitHub: https://github.com/luiz-rafael
- Perfil: Engenheiro de Dados focado em projetar e implementar pipelines e arquiteturas escaláveis que transformam dados brutos em insights acionáveis. Experiência sólida em ETL/ELT, Big Data e streaming em tempo real com Spark, Airflow, Kafka, RabbitMQ, Trino.

Domínio de Python, SQL, PostgreSQL, MongoDB, BigQuery, Firestore, além de armazenamento e processamento de dados com MinIO, Iceberg, ElasticSearch. Experiência em integração de múltiplas fontes — de sistemas legados a APIs e data lakes — garantindo governança, rastreabilidade e alto desempenho.

Especialista em ingestão, modelagem e orquestração de dados, combinando engenharia, arquitetura e automação para entregar soluções confiáveis, escaláveis e prontas para produção. Busco expandir continuamente minha expertise em pipelines complexos, sistemas distribuídos e soluções de dados de ponta a ponta

## Impacto Profissional
- Contribuição substancial:
  - Projeto de vetorização nativa de hashing em Apache Spark via Rust JNI, com paridade matemática entre motores e ganhos de throughput significativos.
  - Arquitetura replicável e documentada, com contratos claros de interoperabilidade e reprodutibilidade.
- Interesse nacional:
  - Solução endereça problemas de escala em processamento de dados, essenciais para setores público e privado (saúde, finanças, telecom, governo), elevando eficiência em pipelines analíticos críticos.
  - Padronização de hash viabiliza interoperabilidade entre plataformas, reduzindo custos de integração e aumentando confiabilidade.
- Métricas e evidências:
  - Validação rigorosa com dados reais e edge cases; paridade total com referência canônica.
  - Framework de deploy e operação que facilita adoção industrial (binários nativos, JAR, guias e pacotes).
- Difusão e replicabilidade:
  - Documentação técnica completa, com instruções de uso, contratos de dados e roadmap de evolução.
  - Estrutura voltada a produção, com diretrizes de observabilidade, segurança e tuning de memória, incentivando adoção por equipes e organizações.

## Declaração de Originalidade e Responsabilidade Técnica
- Este documento e a solução correlata foram concebidos, implementados e validados com rigor técnico por Luiz Rafael de Souza, seguindo boas práticas de engenharia de software e ciência de dados, visando alto desempenho, reprodutibilidade e benefício público através de tecnologias abertas e interoperáveis.
