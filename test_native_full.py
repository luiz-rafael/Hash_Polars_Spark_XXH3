import polars as pl
from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructType, StructField
from pyspark.sql.functions import col, lit
import xxhash
import os

# Constantes
HASH_SEED = 42
MAX_POSITIVE_BIGINT = 0x7FFFFFFFFFFFFFFF

# Função Canônica (Referência)
def canonical_hash(val, seed):
    if val is None:
        return None 
    val_str = str(val)
    h = xxhash.xxh3_64_intdigest(val_str, seed=seed)
    return h & MAX_POSITIVE_BIGINT

def run_full_validation():
    print("=== INICIANDO VALIDAÇÃO ROBUSTA (NATIVE RUST JNI) ===")
    
    # 1. Carregar CNPJs
    cnpjs = []
    try:
        with open('cnpjs-gerados_num_alfanum.txt', 'r') as f:
            content = f.read().strip()
            raw_cnpjs = content.split(';')
            cnpjs = [c.strip() for c in raw_cnpjs if c.strip()]
        print(f"Carregados {len(cnpjs)} CNPJs do arquivo.")
    except Exception as e:
        print(f"Erro ao ler arquivo: {e}")
        return

    # 2. Adicionar Edge Cases
    edge_cases = [
        "", "   ", "São Paulo", "🚀 🐍", "null", "123", "A" * 1000
    ]
    test_data = cnpjs + edge_cases
    print(f"Total de casos de teste: {len(test_data)}")
    
    # 3. Calcular Referência (Polars/Python)
    expected_hashes = {}
    for val in test_data:
        expected_hashes[val] = canonical_hash(val, HASH_SEED)
        
    # 4. Iniciar Spark com JNI e MUITA MEMÓRIA
    spark = SparkSession.builder \
        .appName("NativeValidation") \
        .config("spark.jars", "/opt/spark/native_dist/spark-xxh3.jar") \
        .config("spark.driver.extraClassPath", "/opt/spark/native_dist/spark-xxh3.jar") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .config("spark.memory.offHeap.enabled", "true") \
        .config("spark.memory.offHeap.size", "1g") \
        .getOrCreate()
        
    jvm = spark.sparkContext._jvm
    
    try:
        XXH3Native = jvm.com.example.XXH3Native
        
        valid_inputs = [s for s in test_data if s is not None]
        
        # Serializar
        print("Serializando dados para JNI...")
        # Encode UTF-8 seguro
        all_bytes = b"".join([s.encode("utf-8") for s in valid_inputs])
        lengths = [len(s.encode("utf-8")) for s in valid_inputs]
        
        print(f"Enviando {len(valid_inputs)} itens ({len(all_bytes)} bytes) para Rust...")
        
        # Chamar Nativo
        results_java = XXH3Native.xxh3_hash63_batch(all_bytes, lengths, len(valid_inputs), HASH_SEED)
        
        # Converter para lista Python com cuidado (pode ser grande)
        if results_java is None:
            print("ERRO: Retorno Nativo NULO!")
            return

        results = list(results_java)
        
        # Validar
        mismatches = 0
        for i, val in enumerate(valid_inputs):
            res_spark = results[i]
            res_ref = expected_hashes[val]
            
            if res_spark != res_ref:
                print(f"MISMATCH! Val: '{val}' | Ref: {res_ref} | Spark: {res_spark}")
                mismatches += 1
                if mismatches > 10: break
        
        if mismatches == 0:
            print("\n✅ SUCESSO TOTAL! Todos os hashes (CNPJs + Edge Cases) bateram.")
            print("A implementação Rust JNI é matematicamente idêntica à referência canônica.")
        else:
            print(f"\n❌ FALHA! {mismatches} divergências encontradas.")
            
    except Exception as e:
        print(f"ERRO CRÍTICO NO TESTE: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    run_full_validation()
