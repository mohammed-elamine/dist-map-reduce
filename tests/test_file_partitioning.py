"""
Test script to compare file partitioning strategies.

Demonstrates the improvement of size-aware partitioning over round-robin
when dealing with variable file sizes.
"""

import os
import random
import tempfile
from typing import List, Tuple


def create_test_files(num_files: int, size_distribution: str = "uniform") -> List[Tuple[str, int]]:
    """
    Create temporary test files with various size distributions.
    
    Args:
        num_files: Number of files to create
        size_distribution: "uniform", "variable", "zipfian", or "dominant"
        
    Returns:
        List of (filepath, size) tuples
    """
    temp_dir = tempfile.mkdtemp(prefix="mapreduce_test_")
    files = []
    
    if size_distribution == "uniform":
        # All files same size (100 MB each)
        sizes = [100_000_000] * num_files
        
    elif size_distribution == "variable":
        # Sizes vary from 10 MB to 200 MB
        sizes = [random.randint(10_000_000, 200_000_000) for _ in range(num_files)]
        
    elif size_distribution == "zipfian":
        # Realistic distribution: few large, many small
        sizes = []
        for i in range(num_files):
            # Zipf's law: size proportional to 1/(rank^s) where s=1
            rank = i + 1
            size = int(500_000_000 / rank)  # 500MB / rank
            sizes.append(max(size, 1_000_000))  # Min 1 MB
            
    elif size_distribution == "dominant":
        # One file is 80% of total data
        total_size = 1_000_000_000  # 1 GB total
        dominant_size = int(0.8 * total_size)  # 800 MB
        remaining = total_size - dominant_size
        
        sizes = [dominant_size]
        for _ in range(num_files - 1):
            sizes.append(remaining // (num_files - 1))
    else:
        raise ValueError(f"Unknown distribution: {size_distribution}")
    
    # Create actual files (we'll just track sizes, not create real files)
    for i, size in enumerate(sizes):
        filepath = os.path.join(temp_dir, f"file_{i:03d}.txt")
        files.append((filepath, size))
    
    return files


def round_robin_partition(files: List[Tuple[str, int]], num_workers: int) -> List[List[Tuple[str, int]]]:
    """Original round-robin partitioning (ignores size)."""
    assignments = [[] for _ in range(num_workers)]
    for i, file_info in enumerate(files):
        assignments[i % num_workers].append(file_info)
    return assignments


def size_aware_partition(files: List[Tuple[str, int]], num_workers: int) -> List[List[Tuple[str, int]]]:
    """Improved size-aware greedy partitioning."""
    # Sort by size (largest first)
    sorted_files = sorted(files, key=lambda x: x[1], reverse=True)
    
    # Initialize assignments
    assignments = [[] for _ in range(num_workers)]
    loads = [0] * num_workers
    
    # Greedy assignment
    for file_info in sorted_files:
        fpath, size = file_info
        
        # Find worker with minimum load
        min_idx = loads.index(min(loads))
        
        # Assign file
        assignments[min_idx].append(file_info)
        loads[min_idx] += size
    
    return assignments


def analyze_distribution(assignments: List[List[Tuple[str, int]]], method_name: str) -> dict:
    """Analyze balance quality of a partitioning."""
    num_workers = len(assignments)
    
    # Calculate loads
    loads = []
    for worker_files in assignments:
        total_size = sum(size for _, size in worker_files)
        loads.append(total_size)
    
    # Statistics
    total_data = sum(loads)
    avg_load = total_data / num_workers if num_workers > 0 else 0
    min_load = min(loads)
    max_load = max(loads)
    
    # Deviations
    max_deviation = max(abs(load - avg_load) for load in loads)
    max_deviation_pct = (max_deviation / avg_load * 100) if avg_load > 0 else 0
    
    # Standard deviation
    variance = sum((load - avg_load) ** 2 for load in loads) / num_workers
    std_dev = variance ** 0.5
    
    # Load imbalance ratio
    imbalance_ratio = (max_load / min_load) if min_load > 0 else float('inf')
    
    return {
        'method': method_name,
        'total_data': total_data,
        'avg_load': avg_load,
        'min_load': min_load,
        'max_load': max_load,
        'loads': loads,
        'max_deviation': max_deviation,
        'max_deviation_pct': max_deviation_pct,
        'std_dev': std_dev,
        'imbalance_ratio': imbalance_ratio,
        'assignments': assignments
    }


def print_comparison(rr_stats: dict, sa_stats: dict, distribution: str):
    """Print comparison between round-robin and size-aware."""
    print(f"\n{'='*80}")
    print(f"TEST: {distribution.upper()} FILE SIZE DISTRIBUTION")
    print(f"{'='*80}")
    
    total_mb = rr_stats['total_data'] / (1024 * 1024)
    num_workers = len(rr_stats['loads'])
    num_files = sum(len(files) for files in rr_stats['assignments'])
    
    print(f"\nDataset: {num_files} files, {total_mb:.1f} MB total, {num_workers} workers")
    print(f"Perfect balance: {rr_stats['avg_load'] / (1024*1024):.1f} MB per worker\n")
    
    # Round-robin results
    print(f"{'ROUND-ROBIN (Old Method)':-^80}")
    print("\nWorker Distribution:")
    for i, load in enumerate(rr_stats['loads']):
        load_mb = load / (1024 * 1024)
        deviation = ((load - rr_stats['avg_load']) / rr_stats['avg_load'] * 100) if rr_stats['avg_load'] > 0 else 0
        num_files_worker = len(rr_stats['assignments'][i])
        bar_length = int((load / rr_stats['max_load']) * 40) if rr_stats['max_load'] > 0 else 0
        bar = "█" * bar_length
        print(f"  Worker {i}: {num_files_worker:2d} files, {load_mb:7.1f} MB [{deviation:+6.1f}%] {bar}")
    
    print(f"\nBalance Metrics:")
    print(f"  Max deviation: {rr_stats['max_deviation_pct']:.1f}%")
    print(f"  Std deviation: {rr_stats['std_dev'] / (1024*1024):.1f} MB")
    print(f"  Imbalance ratio: {rr_stats['imbalance_ratio']:.2f}x")
    
    # Size-aware results
    print(f"\n{'SIZE-AWARE GREEDY (New Method)':-^80}")
    print("\nWorker Distribution:")
    for i, load in enumerate(sa_stats['loads']):
        load_mb = load / (1024 * 1024)
        deviation = ((load - sa_stats['avg_load']) / sa_stats['avg_load'] * 100) if sa_stats['avg_load'] > 0 else 0
        num_files_worker = len(sa_stats['assignments'][i])
        bar_length = int((load / sa_stats['max_load']) * 40) if sa_stats['max_load'] > 0 else 0
        bar = "█" * bar_length
        print(f"  Worker {i}: {num_files_worker:2d} files, {load_mb:7.1f} MB [{deviation:+6.1f}%] {bar}")
    
    print(f"\nBalance Metrics:")
    print(f"  Max deviation: {sa_stats['max_deviation_pct']:.1f}%")
    print(f"  Std deviation: {sa_stats['std_dev'] / (1024*1024):.1f} MB")
    print(f"  Imbalance ratio: {sa_stats['imbalance_ratio']:.2f}x")
    
    # Comparison
    print(f"\n{'IMPROVEMENT ANALYSIS':-^80}")
    
    deviation_improvement = ((rr_stats['max_deviation_pct'] - sa_stats['max_deviation_pct']) / 
                            rr_stats['max_deviation_pct'] * 100) if rr_stats['max_deviation_pct'] > 0 else 0
    
    imbalance_improvement = ((rr_stats['imbalance_ratio'] - sa_stats['imbalance_ratio']) / 
                            rr_stats['imbalance_ratio'] * 100) if rr_stats['imbalance_ratio'] > 0 else 0
    
    print(f"\nDeviation improvement: {deviation_improvement:+.1f}%")
    print(f"  Round-robin: {rr_stats['max_deviation_pct']:.1f}% → Size-aware: {sa_stats['max_deviation_pct']:.1f}%")
    
    print(f"\nImbalance ratio improvement: {imbalance_improvement:+.1f}%")
    print(f"  Round-robin: {rr_stats['imbalance_ratio']:.2f}x → Size-aware: {sa_stats['imbalance_ratio']:.2f}x")
    
    if sa_stats['max_deviation_pct'] < rr_stats['max_deviation_pct']:
        print(f"\n✅ Size-aware partitioning is BETTER")
    elif sa_stats['max_deviation_pct'] > rr_stats['max_deviation_pct']:
        print(f"\n⚠️  Round-robin is better (unusual!)")
    else:
        print(f"\n➡️  Both methods perform equally")


def main():
    """Run comprehensive partitioning tests."""
    print("╔" + "═" * 78 + "╗")
    print("║" + " FILE PARTITIONING STRATEGY COMPARISON ".center(78) + "║")
    print("╚" + "═" * 78 + "╝")
    
    num_workers = 4
    
    # Test scenarios
    scenarios = [
        ("uniform", 20, "All files same size (no advantage expected)"),
        ("variable", 20, "Random sizes 10-200 MB (moderate improvement)"),
        ("zipfian", 20, "Realistic: few large, many small (good improvement)"),
        ("dominant", 10, "One file dominates 80% (limitation case)"),
    ]
    
    results = []
    
    for distribution, num_files, description in scenarios:
        print(f"\n{description}")
        
        # Create test files
        files = create_test_files(num_files, distribution)
        
        # Apply both methods
        rr_assignments = round_robin_partition(files, num_workers)
        sa_assignments = size_aware_partition(files, num_workers)
        
        # Analyze
        rr_stats = analyze_distribution(rr_assignments, "Round-Robin")
        sa_stats = analyze_distribution(sa_assignments, "Size-Aware")
        
        # Print comparison
        print_comparison(rr_stats, sa_stats, distribution)
        
        # Store results
        results.append({
            'distribution': distribution,
            'round_robin': rr_stats,
            'size_aware': sa_stats
        })
    
    # Overall summary
    print(f"\n\n{'='*80}")
    print("OVERALL SUMMARY")
    print(f"{'='*80}\n")
    
    print(f"{'Distribution':<15} {'RR Deviation':<15} {'SA Deviation':<15} {'Improvement':<15}")
    print("-" * 80)
    
    for result in results:
        dist = result['distribution']
        rr_dev = result['round_robin']['max_deviation_pct']
        sa_dev = result['size_aware']['max_deviation_pct']
        improvement = ((rr_dev - sa_dev) / rr_dev * 100) if rr_dev > 0 else 0
        
        symbol = "✅" if sa_dev < rr_dev else ("⚠️" if sa_dev > rr_dev else "➡️")
        print(f"{dist:<15} {rr_dev:>6.1f}%         {sa_dev:>6.1f}%         {improvement:>+6.1f}%  {symbol}")
    
    print("\n" + "=" * 80)
    print("CONCLUSION")
    print("=" * 80)
    print("""
Size-aware greedy partitioning significantly improves load balance for
datasets with variable file sizes. The improvement is most pronounced
when files have diverse sizes (10-100x variation).

For uniform file sizes, both methods perform equally well.
For extreme cases (one dominant file > 50% of data), additional strategies
like block splitting are needed.

Recommendation: Use size-aware partitioning by default (now implemented).
""")


if __name__ == "__main__":
    main()
