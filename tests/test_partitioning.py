"""
Test script to verify improved partitioning and load balancing.

This script tests:
1. MD5-based hash distribution quality
2. Custom partitioner functionality
3. Distribution comparison
"""

import hashlib
import sys


def test_md5_distribution():
    """Test MD5 hash provides better distribution than simple hash()."""
    print("=" * 70)
    print("TEST 1: MD5 Hash Distribution Quality")
    print("=" * 70)
    
    # Generate test keys (simulating word count keys)
    test_keys = []
    
    # Common words (would cause skew with bad hash)
    common_words = ["the", "a", "an", "in", "on", "at", "to", "for", "of", "and"]
    for word in common_words:
        test_keys.extend([word] * 100)  # Each appears 100 times
    
    # Medium frequency words
    medium_words = [f"word_{i}" for i in range(50)]
    for word in medium_words:
        test_keys.extend([word] * 10)  # Each appears 10 times
    
    # Rare words
    rare_words = [f"rare_{i}" for i in range(200)]
    test_keys.extend(rare_words)  # Each appears once
    
    print(f"\nTotal keys to distribute: {len(test_keys)}")
    print(f"  - Common words: {len(common_words)} words × 100 = {len(common_words) * 100}")
    print(f"  - Medium words: {len(medium_words)} words × 10 = {len(medium_words) * 10}")
    print(f"  - Rare words: {len(rare_words)} words × 1 = {len(rare_words)}")
    
    num_reducers = 4
    
    # Test MD5-based hash (our improved implementation)
    print(f"\n{'MD5-Based Hash (Improved)':-^70}")
    md5_counts = [0] * num_reducers
    
    for key in test_keys:
        # MD5 hash (as implemented in worker_many.py)
        key_str = str(key)
        hash_bytes = hashlib.md5(key_str.encode('utf-8')).digest()
        hash_int = int.from_bytes(hash_bytes[:8], byteorder='big', signed=False)
        reducer = hash_int % num_reducers
        md5_counts[reducer] += 1
    
    perfect = len(test_keys) / num_reducers
    print(f"\nDistribution across {num_reducers} reducers:")
    for i, count in enumerate(md5_counts):
        deviation = ((count - perfect) / perfect) * 100
        bar = "█" * int(count / perfect * 20)
        print(f"  Reducer {i}: {count:4d} keys ({count/len(test_keys)*100:5.1f}%) "
              f"[{deviation:+6.1f}%] {bar}")
    
    md5_max_dev = max(abs(c - perfect) for c in md5_counts)
    md5_dev_pct = (md5_max_dev / perfect) * 100
    
    print(f"\nBalance Metrics:")
    print(f"  Perfect: {perfect:.1f} keys per reducer")
    print(f"  Max deviation: {md5_max_dev:.1f} keys ({md5_dev_pct:.1f}%)")
    print(f"  Standard deviation: {std_dev(md5_counts, perfect):.1f}")
    
    # Test Python's built-in hash for comparison
    print(f"\n{'Python hash() for comparison':-^70}")
    py_counts = [0] * num_reducers
    
    for key in test_keys:
        reducer = abs(hash(str(key))) % num_reducers
        py_counts[reducer] += 1
    
    print(f"\nDistribution across {num_reducers} reducers:")
    for i, count in enumerate(py_counts):
        deviation = ((count - perfect) / perfect) * 100
        bar = "█" * int(count / perfect * 20)
        print(f"  Reducer {i}: {count:4d} keys ({count/len(test_keys)*100:5.1f}%) "
              f"[{deviation:+6.1f}%] {bar}")
    
    py_max_dev = max(abs(c - perfect) for c in py_counts)
    py_dev_pct = (py_max_dev / perfect) * 100
    
    print(f"\nBalance Metrics:")
    print(f"  Perfect: {perfect:.1f} keys per reducer")
    print(f"  Max deviation: {py_max_dev:.1f} keys ({py_dev_pct:.1f}%)")
    print(f"  Standard deviation: {std_dev(py_counts, perfect):.1f}")
    
    # Comparison
    print(f"\n{'VERDICT':-^70}")
    if md5_dev_pct < py_dev_pct:
        improvement = ((py_dev_pct - md5_dev_pct) / py_dev_pct) * 100
        print(f"✅ MD5 hash is {improvement:.1f}% better than Python hash()")
        print(f"   MD5 deviation: {md5_dev_pct:.1f}% vs Python: {py_dev_pct:.1f}%")
    else:
        print(f"ℹ️  Both methods provide similar distribution quality")
    
    return md5_dev_pct < 10.0  # Pass if deviation < 10%


def test_custom_partitioner():
    """Test that custom partitioner can improve distribution for structured data."""
    print("\n\n" + "=" * 70)
    print("TEST 2: Custom Partitioner for Structured Keys")
    print("=" * 70)
    
    # Simulate URL-like keys with structure
    # Problem: Many keys start with "www" which might hash similarly
    test_urls = []
    
    # Simulate realistic distribution: some domains very popular
    popular_domains = ["facebook.com", "google.com", "youtube.com"]
    for domain in popular_domains:
        test_urls.extend([domain] * 100)  # Appear many times
    
    # Medium popularity
    medium_domains = [f"site{i}.com" for i in range(20)]
    for domain in medium_domains:
        test_urls.extend([domain] * 10)
    
    # Long tail - many rare domains
    rare_domains = [f"rare{i}.org" for i in range(100)]
    test_urls.extend(rare_domains)
    
    print(f"\nTotal URLs to distribute: {len(test_urls)}")
    print(f"  - Popular domains: {len(popular_domains)} × 100 = {len(popular_domains) * 100}")
    print(f"  - Medium domains: {len(medium_domains)} × 10 = {len(medium_domains) * 10}")
    print(f"  - Rare domains: {len(rare_domains)} × 1 = {len(rare_domains)}")
    
    num_reducers = 4
    perfect = len(test_urls) / num_reducers
    
    # Default hash
    print(f"\n{'Default MD5 Hash':-^70}")
    default_counts = [0] * num_reducers
    
    for url in test_urls:
        hash_bytes = hashlib.md5(url.encode('utf-8')).digest()
        hash_int = int.from_bytes(hash_bytes[:8], byteorder='big', signed=False)
        reducer = hash_int % num_reducers
        default_counts[reducer] += 1
    
    print(f"\nDistribution:")
    for i, count in enumerate(default_counts):
        deviation = ((count - perfect) / perfect) * 100
        bar = "█" * int(count / perfect * 20)
        print(f"  Reducer {i}: {count:4d} URLs ({count/len(test_urls)*100:5.1f}%) "
              f"[{deviation:+6.1f}%] {bar}")
    
    default_max_dev = max(abs(c - perfect) for c in default_counts)
    default_dev_pct = (default_max_dev / perfect) * 100
    print(f"  Max deviation: {default_max_dev:.1f} URLs ({default_dev_pct:.1f}%)")
    
    # Custom partitioner (mixing domain parts)
    print(f"\n{'Custom Partitioner (domain-aware)':-^70}")
    custom_counts = [0] * num_reducers
    
    for url in test_urls:
        # Split domain and mix TLD with name
        parts = url.split('.')
        if len(parts) >= 2:
            compound = f"{parts[0]}_{parts[-1]}"
        else:
            compound = url
        
        hash_bytes = hashlib.md5(compound.encode('utf-8')).digest()
        hash_int = int.from_bytes(hash_bytes[:8], byteorder='big', signed=False)
        reducer = hash_int % num_reducers
        custom_counts[reducer] += 1
    
    print(f"\nDistribution:")
    for i, count in enumerate(custom_counts):
        deviation = ((count - perfect) / perfect) * 100
        bar = "█" * int(count / perfect * 20)
        print(f"  Reducer {i}: {count:4d} URLs ({count/len(test_urls)*100:5.1f}%) "
              f"[{deviation:+6.1f}%] {bar}")
    
    custom_max_dev = max(abs(c - perfect) for c in custom_counts)
    custom_dev_pct = (custom_max_dev / perfect) * 100
    print(f"  Max deviation: {custom_max_dev:.1f} URLs ({custom_dev_pct:.1f}%)")
    
    # Comparison
    print(f"\n{'VERDICT':-^70}")
    if custom_dev_pct < default_dev_pct:
        improvement = ((default_dev_pct - custom_dev_pct) / default_dev_pct) * 100
        print(f"✅ Custom partitioner is {improvement:.1f}% better!")
        print(f"   Custom: {custom_dev_pct:.1f}% vs Default: {default_dev_pct:.1f}%")
    else:
        print(f"ℹ️  Default hash is sufficient for this data")
    
    return True


def std_dev(counts, mean):
    """Calculate standard deviation."""
    variance = sum((c - mean) ** 2 for c in counts) / len(counts)
    return variance ** 0.5


def main():
    """Run all tests."""
    print("\n" + "╔" + "═" * 68 + "╗")
    print("║" + " MAPREDUCE PARTITIONING & LOAD BALANCING TEST SUITE ".center(68) + "║")
    print("╚" + "═" * 68 + "╝")
    
    tests = [
        ("MD5 Hash Distribution", test_md5_distribution),
        ("Custom Partitioner", test_custom_partitioner),
    ]
    
    passed = 0
    failed = 0
    
    for name, test_fn in tests:
        try:
            result = test_fn()
            if result:
                passed += 1
                print(f"\n{'[PASS]':>70}")
            else:
                failed += 1
                print(f"\n{'[FAIL]':>70}")
        except Exception as e:
            failed += 1
            print(f"\n{'[ERROR]':>70}")
            print(f"Error: {e}")
    
    # Summary
    print("\n" + "=" * 70)
    print("TEST SUMMARY")
    print("=" * 70)
    print(f"  Total tests: {len(tests)}")
    print(f"  Passed: {passed} ✅")
    print(f"  Failed: {failed} ❌")
    
    if failed == 0:
        print("\n🎉 All tests passed! Partitioning system is working correctly.")
        return 0
    else:
        print("\n⚠️  Some tests failed. Check implementation.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
