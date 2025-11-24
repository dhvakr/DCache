package me.dhvakr;

import me.dhvakr.dcache.CacheBuilder;

import java.util.concurrent.TimeUnit;

public class DCacheDemo {

    public static void main(String[] args) throws InterruptedException {
        // Build cache
        DCache<String, String> cache = CacheBuilder.<String, String>newBuilder()
                .maximumSize(3)
                .expireAfterWrite(5, TimeUnit.SECONDS)
                .cleanupInterval(2, TimeUnit.SECONDS)
                .build();

        // Insert entries
        cache.put("user:1", "Alice");
        cache.put("user:2", "Bob");
        cache.put("user:3", "Charlie");

        System.out.println("Get user:1: " + cache.get("user:1")); // Alice

        // This will evict user:2 (LRU)
        cache.put("user:4", "Diana");

        System.out.println("Get user:2: " + cache.get("user:2")); // null (evicted)
        System.out.println("Get user:4: " + cache.get("user:4")); // Diana

        // Wait for TTL expiration
        Thread.sleep(6000);

        System.out.println("Get user:1 after TTL: " + cache.get("user:1")); // null

        // Stats
        System.out.println(cache.getStats());

        cache.shutdown();
    }
}