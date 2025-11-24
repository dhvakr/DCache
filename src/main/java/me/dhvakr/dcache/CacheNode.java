package me.dhvakr.dcache;

/**
 * Node in the doubly-linked list representing a cache entry.
 * Contains key, value, TTL metadata, and pointers for LRU ordering.
 */
public class CacheNode<K, V> {
    public final K key;
    public volatile V value;
    public volatile long expirationTime; // System.nanoTime() when this expires

    public CacheNode<K, V> prev;
    public CacheNode<K, V> next;
    
    public CacheNode(K key, V value, long ttlNanos) {
        this.key = key;
        this.value = value;
        this.expirationTime = ttlNanos > 0 
            ? System.nanoTime() + ttlNanos 
            : Long.MAX_VALUE; // Never expires
    }

    public boolean isExpired() {
        return expirationTime != Long.MAX_VALUE 
            && System.nanoTime() > expirationTime;
    }

    public void updateExpiration(long ttlNanos) {
        this.expirationTime = ttlNanos > 0 
            ? System.nanoTime() + ttlNanos 
            : Long.MAX_VALUE;
    }
}
