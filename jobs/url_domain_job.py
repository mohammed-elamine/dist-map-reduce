"""
Example job: URL domain analysis with custom partitioner for better load balancing.

This job demonstrates how to use a custom partitioner to handle data with
known structure (URLs) to achieve better distribution across reducers.

Task: Count occurrences of each domain in a list of URLs.
"""

import hashlib
from urllib.parse import urlparse


def mapper(filename, line):
    """
    Extract domain from URL and emit count.
    
    Args:
        filename (str): Input file name
        line (str): URL string
        
    Yields:
        tuple: (domain, 1)
    """
    line = line.strip()
    if not line or line.startswith('#'):
        return
    
    try:
        # Parse URL and extract domain
        parsed = urlparse(line if line.startswith('http') else f'http://{line}')
        domain = parsed.netloc or parsed.path.split('/')[0]
        
        # Clean domain (remove www. prefix)
        if domain.startswith('www.'):
            domain = domain[4:]
        
        if domain:
            yield (domain, 1)
    except Exception:
        # Skip malformed URLs
        pass


def reducer(key, values):
    """
    Sum domain counts.
    
    Args:
        key (str): Domain name
        values (list): List of counts (all 1s from mapper)
        
    Yields:
        tuple: (domain, total_count)
    """
    total = sum(values)
    yield (key, total)


def combiner(key, values):
    """
    Pre-aggregate counts on mapper side (identical to reducer for count).
    
    Args:
        key (str): Domain name
        values (list): List of counts
        
    Yields:
        tuple: (domain, partial_count)
    """
    partial_sum = sum(values)
    yield (key, partial_sum)


def partitioner(domain, num_reducers):
    """
    Custom partitioner for URL domains.
    
    Strategy: Hash the top-level domain (TLD) separately from the domain name
    to ensure better distribution. This prevents all .com domains from 
    clustering together.
    
    Args:
        domain (str): Domain name (e.g., "example.com")
        num_reducers (int): Number of reducers
        
    Returns:
        int: Target reducer index (0 to num_reducers-1)
    """
    # Split domain into parts
    parts = domain.split('.')
    
    if len(parts) >= 2:
        # Extract TLD and domain name
        tld = parts[-1]  # .com, .org, .net, etc.
        name = '.'.join(parts[:-1])  # everything before TLD
        
        # Create a compound key mixing both parts
        # This prevents all .com domains from hashing similarly
        compound_key = f"{name}_{tld}"
    else:
        compound_key = domain
    
    # Use MD5 for consistent hashing
    hash_bytes = hashlib.md5(compound_key.encode('utf-8')).digest()
    hash_int = int.from_bytes(hash_bytes[:8], byteorder='big', signed=False)
    
    return hash_int % num_reducers


# Example usage and test
if __name__ == "__main__":
    # Test the partitioner distribution
    print("Testing custom partitioner for URL domains...")
    print("-" * 60)
    
    # Simulate realistic URL distribution
    test_domains = [
        "facebook.com", "google.com", "youtube.com", "amazon.com",
        "twitter.com", "instagram.com", "linkedin.com", "reddit.com",
        "wikipedia.org", "github.com", "stackoverflow.com", "medium.com",
        "netflix.com", "spotify.com", "apple.com", "microsoft.com",
        "yahoo.com", "ebay.com", "cnn.com", "nytimes.com"
    ]
    
    # Add some duplicates with .org, .net variations
    test_domains.extend([
        "example.org", "test.net", "demo.io", "sample.edu",
        "mysite.co", "yoursite.com", "theirsite.org", "oursite.net"
    ])
    
    num_reducers = 4
    reducer_counts = [0] * num_reducers
    reducer_domains = [[] for _ in range(num_reducers)]
    
    # Test partitioner
    for domain in test_domains:
        reducer = partitioner(domain, num_reducers)
        reducer_counts[reducer] += 1
        reducer_domains[reducer].append(domain)
    
    print(f"Distribution of {len(test_domains)} domains across {num_reducers} reducers:\n")
    
    for i in range(num_reducers):
        count = reducer_counts[i]
        percentage = (count / len(test_domains)) * 100
        print(f"Reducer {i}: {count:2d} domains ({percentage:5.1f}%)")
        print(f"  Domains: {', '.join(reducer_domains[i][:5])}")
        if len(reducer_domains[i]) > 5:
            print(f"           ... and {len(reducer_domains[i]) - 5} more")
        print()
    
    # Calculate balance metric
    perfect = len(test_domains) / num_reducers
    max_deviation = max(abs(c - perfect) for c in reducer_counts)
    print(f"Balance metric:")
    print(f"  Perfect distribution: {perfect:.1f} domains per reducer")
    print(f"  Max deviation: {max_deviation:.1f} domains ({max_deviation/perfect*100:.1f}%)")
    
    # Compare with default hash
    print("\n" + "=" * 60)
    print("Comparison with default hash partitioning:")
    print("=" * 60 + "\n")
    
    default_counts = [0] * num_reducers
    for domain in test_domains:
        # Default: simple hash
        hash_bytes = hashlib.md5(domain.encode('utf-8')).digest()
        hash_int = int.from_bytes(hash_bytes[:8], byteorder='big', signed=False)
        reducer = hash_int % num_reducers
        default_counts[reducer] += 1
    
    print("Default hash distribution:")
    for i in range(num_reducers):
        count = default_counts[i]
        percentage = (count / len(test_domains)) * 100
        print(f"Reducer {i}: {count:2d} domains ({percentage:5.1f}%)")
    
    default_max_dev = max(abs(c - perfect) for c in default_counts)
    print(f"\nDefault max deviation: {default_max_dev:.1f} domains ({default_max_dev/perfect*100:.1f}%)")
    
    # Verdict
    print("\n" + "=" * 60)
    if max_deviation < default_max_dev:
        print("✅ Custom partitioner provides BETTER balance!")
    elif max_deviation > default_max_dev:
        print("⚠️  Default hash provides better balance (custom not needed)")
    else:
        print("➡️  Both methods provide similar balance")
    print("=" * 60)
