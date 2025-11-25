"""
Test multi-language word count functionality
"""

import sys
import os

# Add parent directory to path to import job module
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from jobs.wordcount_job import mapper, reducer, combiner


def test_russian_text():
    """Test Russian (Cyrillic) text processing"""
    test_line = "Извлечь первую страницу PDF файла под курсором и сохранить"
    
    words = list(mapper("test", test_line))
    
    print("Russian text test:")
    print(f"Input: {test_line}")
    print(f"Output: {words[:5]}...")  # First 5 words
    print(f"Total words: {len(words)}")
    
    # Verify Cyrillic words are lowercase
    assert words[0][0] == "извлечь"
    assert words[1][0] == "первую"
    assert all(word[1] == 1 for word in words)
    print("✓ Russian text processed correctly\n")


def test_mixed_languages():
    """Test mixed Russian and English text"""
    test_line = "Извлечь первую страницу PDF файла под курсором"
    
    words = list(mapper("test", test_line))
    
    print("Mixed language test:")
    print(f"Input: {test_line}")
    print(f"Output: {words}")
    print(f"Total words: {len(words)}")
    
    # Check that both Cyrillic and Latin words are extracted
    word_set = {word[0] for word in words}
    assert "извлечь" in word_set  # Cyrillic
    assert "pdf" in word_set  # Latin
    print("✓ Mixed languages processed correctly\n")


def test_punctuation_filtering():
    """Test that punctuation and special characters are filtered"""
    test_line = "Код TOTALCMD#BAR#DATA %COMMANDER_PATH%"
    
    words = list(mapper("test", test_line))
    
    print("Punctuation filtering test:")
    print(f"Input: {test_line}")
    print(f"Output: {words}")
    
    # Check that words are extracted without special chars
    word_set = {word[0] for word in words}
    assert "код" in word_set
    assert "totalcmd" in word_set
    assert "bar" in word_set
    assert "data" in word_set
    assert "commander_path" in word_set
    # Check that standalone symbols are filtered
    assert "#" not in word_set
    assert "%" not in word_set
    print("✓ Punctuation filtered correctly\n")


def test_url_handling():
    """Test URL and special format handling"""
    test_line = "https://winampplugins.co.uk/curl/ http://osxh.ru/terminal/command/curl"
    
    words = list(mapper("test", test_line))
    
    print("URL handling test:")
    print(f"Input: {test_line}")
    print(f"Output: {words}")
    
    # URLs should be split into components
    word_set = {word[0] for word in words}
    assert "https" in word_set
    assert "winampplugins" in word_set
    assert "curl" in word_set
    print("✓ URLs processed correctly\n")


def test_reducer():
    """Test reducer combines counts correctly"""
    test_words = [("word", 1), ("word", 1), ("word", 1)]
    
    result = list(reducer("word", [w[1] for w in test_words]))
    
    print("Reducer test:")
    print(f"Input: {test_words}")
    print(f"Output: {result}")
    
    assert result[0] == ("word", 3)
    print("✓ Reducer works correctly\n")


def test_combiner():
    """Test combiner (same as reducer for word count)"""
    test_words = [("test", 1), ("test", 1)]
    
    result = list(combiner("test", [w[1] for w in test_words]))
    
    print("Combiner test:")
    print(f"Input: {test_words}")
    print(f"Output: {result}")
    
    assert result[0] == ("test", 2)
    print("✓ Combiner works correctly\n")


def test_real_sample():
    """Test with actual sample from user's file"""
    test_lines = [
        "Извлечь первую страницу PDF файла под курсором и сохранить в другую панель в именной PNG файл",
        "Код TOTALCMD#BAR#DATA",
        "%COMMANDER_PATH%\\TCIMG.exe",
        "Андрей, спасибо большое за создание данной темы и подробное описание подключения функционала.",
        "Недавно открыл для себя новую утилиту для интернет операций."
    ]
    
    print("Real sample test:")
    all_words = []
    for line in test_lines:
        words = list(mapper("test", line))
        all_words.extend(words)
    
    # Count occurrences
    word_counts = {}
    for word, count in all_words:
        word_counts[word] = word_counts.get(word, 0) + count
    
    print(f"Total unique words: {len(word_counts)}")
    print(f"Total word occurrences: {sum(word_counts.values())}")
    print("\nTop 10 words:")
    sorted_words = sorted(word_counts.items(), key=lambda x: x[1], reverse=True)[:10]
    for word, count in sorted_words:
        print(f"  {word}: {count}")
    
    # Verify some expected words
    assert "для" in word_counts  # Russian word appears multiple times
    assert "pdf" in word_counts
    print("\n✓ Real sample processed correctly\n")


def test_multilang_wordcount():
    """Test full MapReduce word count with Russian sample data"""
    print("Full MapReduce test with Russian sample:")
    
    # Read Russian sample file
    sample_file = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "data", "russian_sample.txt"
    )
    
    if not os.path.exists(sample_file):
        print(f"✗ Sample file not found: {sample_file}")
        return
    
    with open(sample_file, 'r', encoding='utf-8') as f:
        lines = f.readlines()
    
    print(f"Processing {len(lines)} lines from russian_sample.txt...")
    
    # Map phase - process all lines
    map_output = []
    for i, line in enumerate(lines):
        words = list(mapper(f"line_{i}", line.strip()))
        map_output.extend(words)
    
    print(f"Map phase output: {len(map_output)} word occurrences")
    
    # Shuffle phase - group by word
    shuffled = {}
    for word, count in map_output:
        if word not in shuffled:
            shuffled[word] = []
        shuffled[word].append(count)
    
    print(f"Shuffle phase output: {len(shuffled)} unique words")
    
    # Reduce phase - aggregate counts
    final_counts = {}
    for word, counts in shuffled.items():
        result = list(reducer(word, counts))
        if result:
            final_counts[result[0][0]] = result[0][1]
    
    print(f"Reduce phase output: {len(final_counts)} final word counts")
    
    # Sort by count descending
    sorted_words = sorted(final_counts.items(), key=lambda x: x[1], reverse=True)
    
    # Display top 20 words
    print("\nTop 20 words:")
    for word, count in sorted_words[:20]:
        print(f"  {word}: {count}")
    
    # Verify expected results
    assert "для" in final_counts, "Expected Russian word 'для' not found"
    assert "pdf" in final_counts, "Expected word 'pdf' not found"
    assert final_counts.get("для", 0) >= 2, "Word 'для' should appear at least twice"
    assert all(count >= 1 for count in final_counts.values()), "All counts should be >= 1"
    
    print(f"\n✓ Full MapReduce processed {len(lines)} lines correctly")
    print(f"✓ Found {len(final_counts)} unique words")
    print(f"✓ Total word occurrences: {sum(final_counts.values())}")
    
    # Store results to outputs directory
    output_dir = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "outputs"
    )
    os.makedirs(output_dir, exist_ok=True)
    
    output_file = os.path.join(output_dir, "russian_wordcount_test_results.txt")
    with open(output_file, 'w', encoding='utf-8') as f:
        f.write("Russian Sample Word Count Results\n")
        f.write("="*60 + "\n\n")
        f.write(f"Input file: data/russian_sample.txt\n")
        f.write(f"Lines processed: {len(lines)}\n")
        f.write(f"Unique words: {len(final_counts)}\n")
        f.write(f"Total word occurrences: {sum(final_counts.values())}\n\n")
        f.write("Word Counts (sorted by frequency):\n")
        f.write("-"*60 + "\n")
        for word, count in sorted_words:
            f.write(f"{word}: {count}\n")
    
    print(f"\n✓ Results saved to: {output_file}\n")


if __name__ == "__main__":
    print("="*60)
    print("Multi-language Word Count Tests")
    print("="*60)
    print()
    
    test_russian_text()
    test_mixed_languages()
    test_punctuation_filtering()
    test_url_handling()
    test_reducer()
    test_combiner()
    test_real_sample()
    test_multilang_wordcount()
    
    print("="*60)
    print("All tests passed! ✓")
    print("="*60)
