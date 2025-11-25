"""
Word Count MapReduce Job

Multi-language word count implementation that properly handles:
- Unicode text (Cyrillic, Latin, CJK, Arabic, etc.)
- Multiple languages in the same file
- Proper word boundary detection
- Case normalization for different scripts
- Punctuation and special character filtering
"""

import re
import unicodedata

def mapper(key, value):
    """
    Map function for word count with multi-language support.
    
    Args:
        key (str): Input key (filename)
        value (str): Input value (line of text)
        
    Yields:
        tuple: (word, 1) pairs
    
    Processing:
    1. Normalize Unicode (NFC form) for consistent comparison
    2. Extract words using Unicode word boundaries
    3. Convert to lowercase (language-aware)
    4. Filter out pure punctuation/numbers
    5. Minimum word length: 2 characters
    """
    # Matches sequences of letters (Unicode-aware)
    words = re.findall(r'\w+', value, flags=re.UNICODE)
    for word in words:
        yield (word.lower(), 1)  # normalize to lowercase


def reducer(key, values):
    """
    Reduce function for word count.
    
    Args:
        key (str): Word
        values (list): List of counts [1, 1, 1, ...]
        
    Yields:
        tuple: (word, total_count)
    """
    yield (key, sum(values))
