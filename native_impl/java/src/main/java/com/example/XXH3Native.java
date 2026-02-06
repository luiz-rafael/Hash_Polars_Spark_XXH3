package com.example;

public class XXH3Native {
    static {
        try {
            System.loadLibrary("xxh3_native");
        } catch (UnsatisfiedLinkError e) {
            System.err.println("Failed to load library: " + e.getMessage());
            throw e;
        }
    }
    
    // Batch processing:
    // data: Todos os bytes concatenados
    // lengths: Array com o tamanho de cada string
    // count: numero de strings
    // seed: semente
    public static native long[] xxh3_hash63_batch(byte[] data, int[] lengths, int count, long seed);
}
