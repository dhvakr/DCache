package me.dhvakr;

import me.dhvakr.dcache.CacheNode;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.atomic.AtomicLong;

/**
 * High-performance in-memory cache with LRU eviction and per-entry TTL.
 * Thread-safe using ConcurrentHashMap + fine-grained locking.
 * 
 * @author Divakaran T
 */
public class DCache<K, V> {
    
    private final ConcurrentHashMap<K, CacheNode<K, V>> cache;
    private final ReentrantLock accessLock;
    
    // LRU doubly-linked list sentinels
    private final CacheNode<K, V> head; // Most recently used
    private final CacheNode<K, V> tail; // Least recently used
    
    private final int maxSize;
    private final long defaultTtlNanos;
    private volatile int currentSize;
    
    // Background cleanup
    private final ScheduledExecutorService cleanupExecutor;
    
    // Stats (optional but useful for benchmarking)
    private final AtomicLong hitCount;
    private final AtomicLong missCount;
    
    // Package-private constructor (use CacheBuilder)
    public DCache(int maxSize, long ttl, TimeUnit timeUnit, long cleanupIntervalMs) {
        this.maxSize = maxSize;
        this.defaultTtlNanos = timeUnit.toNanos(ttl);
        this.cache = new ConcurrentHashMap<>(maxSize);
        this.accessLock = new ReentrantLock();
        this.currentSize = 0;
        
        // Initialize sentinel nodes (dummy head/tail)
        this.head = new CacheNode<>(null, null, 0);
        this.tail = new CacheNode<>(null, null, 0);
        head.next = tail;
        tail.prev = head;
        
        this.hitCount = new AtomicLong(0);
        this.missCount = new AtomicLong(0);
        
        // Start background cleanup task
        this.cleanupExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "DCache-Cleanup");
            t.setDaemon(true); // Won't prevent JVM shutdown
            return t;
        });
        
        cleanupExecutor.scheduleAtFixedRate(
            this::cleanupExpiredEntries,
            cleanupIntervalMs,
            cleanupIntervalMs,
            TimeUnit.MILLISECONDS
        );
    }
    
    /**
     * Retrieves value for the given key, updating LRU order.
     * Returns null if key doesn't exist or entry is expired.
     */
    public V get(K key) {
        CacheNode<K, V> node = cache.get(key);
        
        if (node == null) {
            missCount.incrementAndGet();
            return null;
        }
        
        // Check expiration before acquiring lock
        if (node.isExpired()) {
            missCount.incrementAndGet();
            remove(key); // Lazy cleanup
            return null;
        }
        
        hitCount.incrementAndGet();
        
        // Move to head (mark as recently used)
        accessLock.lock();
        try {
            moveToHead(node);
        } finally {
            accessLock.unlock();
        }
        
        return node.value;
    }
    
    /**
     * Inserts or updates a key-value pair with default TTL.
     * Evicts LRU entry if cache is full.
     */
    public void put(K key, V value) {
        put(key, value, defaultTtlNanos, TimeUnit.NANOSECONDS);
    }
    
    /**
     * Inserts or updates a key-value pair with custom TTL.
     */
    public void put(K key, V value, long ttl, TimeUnit timeUnit) {
        long ttlNanos = timeUnit.toNanos(ttl);
        
        accessLock.lock();
        try {
            CacheNode<K, V> existingNode = cache.get(key);
            
            if (existingNode != null) {
                // Update existing entry
                existingNode.value = value;
                existingNode.updateExpiration(ttlNanos);
                moveToHead(existingNode);
                return;
            }
            
            // Check if we need to evict
            if (currentSize >= maxSize) {
                evictLRU();
            }
            
            // Create and insert new node
            CacheNode<K, V> newNode = new CacheNode<>(key, value, ttlNanos);
            cache.put(key, newNode);
            addToHead(newNode);
            currentSize++;
            
        } finally {
            accessLock.unlock();
        }
    }
    
    /**
     * Removes a key from the cache.
     */
    public V remove(K key) {
        accessLock.lock();
        try {
            CacheNode<K, V> node = cache.remove(key);
            if (node != null) {
                removeNode(node);
                currentSize--;
                return node.value;
            }
            return null;
        } finally {
            accessLock.unlock();
        }
    }
    
    /**
     * Clears all entries from the cache.
     */
    public void clear() {
        accessLock.lock();
        try {
            cache.clear();
            head.next = tail;
            tail.prev = head;
            currentSize = 0;
        } finally {
            accessLock.unlock();
        }
    }
    
    // ========== LRU Doubly-Linked List Operations ==========
    
    /**
     * Adds node to the head (most recently used position).
     * Must be called with accessLock held.
     */
    private void addToHead(CacheNode<K, V> node) {
        node.prev = head;
        node.next = head.next;
        head.next.prev = node;
        head.next = node;
    }
    
    /**
     * Removes node from its current position in the list.
     * Must be called with accessLock held.
     */
    private void removeNode(CacheNode<K, V> node) {
        node.prev.next = node.next;
        node.next.prev = node.prev;
    }
    
    /**
     * Moves node to head (marks as recently used).
     * Must be called with accessLock held.
     */
    private void moveToHead(CacheNode<K, V> node) {
        removeNode(node);
        addToHead(node);
    }
    
    /**
     * Evicts the least recently used entry (tail).
     * Must be called with accessLock held.
     */
    private void evictLRU() {
        CacheNode<K, V> lru = tail.prev;
        if (lru != head) { // Ensure we don't remove sentinel
            removeNode(lru);
            cache.remove(lru.key);
            currentSize--;
        }
    }
    
    // ========== Background Cleanup ==========
    
    /**
     * Periodically removes expired entries.
     * Runs in background thread.
     */
    private void cleanupExpiredEntries() {
        cache.forEach((key, node) -> {
            if (node.isExpired()) {
                remove(key);
            }
        });
    }
    
    // ========== Utility Methods ==========
    
    public int size() {
        return currentSize;
    }
    
    public boolean containsKey(K key) {
        CacheNode<K, V> node = cache.get(key);
        return node != null && !node.isExpired();
    }
    
    public CacheStats getStats() {
        return new CacheStats(hitCount.get(), missCount.get());
    }
    
    /**
     * Gracefully shutdown background tasks.
     * Call this before application shutdown.
     */
    public void shutdown() {
        cleanupExecutor.shutdown();
        try {
            if (!cleanupExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                cleanupExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            cleanupExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
    
    // Simple stats class
    public static class CacheStats {
        private final long hits;
        private final long misses;
        
        CacheStats(long hits, long misses) {
            this.hits = hits;
            this.misses = misses;
        }
        
        public long getHits() { return hits; }
        public long getMisses() { return misses; }
        public double getHitRate() {
            long total = hits + misses;
            return total == 0 ? 0.0 : (double) hits / total;
        }
        
        @Override
        public String toString() {
            return String.format("Hits: %d, Misses: %d, Hit Rate: %.2f%%", 
                hits, misses, getHitRate() * 100);
        }
    }
}