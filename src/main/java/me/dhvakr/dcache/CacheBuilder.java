package me.dhvakr.dcache;

import me.dhvakr.DCache;

import java.util.concurrent.TimeUnit;

/**
 * Builder for DCache with fluent API.
 * 
 * Example:
 * <pre>
 * DCache<String, User> cache = CacheBuilder.newBuilder()
 *     .maximumSize(10000)
 *     .expireAfterWrite(10, TimeUnit.MINUTES)
 *     .cleanupInterval(30, TimeUnit.SECONDS)
 *     .build();
 * </pre>
 */
public class CacheBuilder<K, V> {
    
    private int maxSize = 1000;
    private long ttl = 10;
    private TimeUnit ttlUnit = TimeUnit.MINUTES;
    private long cleanupIntervalMs = 60000; // 1 minute default
    
    private CacheBuilder() {}
    
    public static <K, V> CacheBuilder<K, V> newBuilder() {
        return new CacheBuilder<>();
    }
    
    public CacheBuilder<K, V> maximumSize(int maxSize) {
        if (maxSize <= 0) {
            throw new IllegalArgumentException("maxSize must be positive");
        }
        this.maxSize = maxSize;
        return this;
    }
    
    public CacheBuilder<K, V> expireAfterWrite(long duration, TimeUnit unit) {
        if (duration <= 0) {
            throw new IllegalArgumentException("duration must be positive");
        }
        this.ttl = duration;
        this.ttlUnit = unit;
        return this;
    }
    
    public CacheBuilder<K, V> cleanupInterval(long interval, TimeUnit unit) {
        if (interval <= 0) {
            throw new IllegalArgumentException("interval must be positive");
        }
        this.cleanupIntervalMs = unit.toMillis(interval);
        return this;
    }
    
    public DCache<K, V> build() {
        return new DCache<>(maxSize, ttl, ttlUnit, cleanupIntervalMs);
    }
}