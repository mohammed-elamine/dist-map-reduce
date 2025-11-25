#!/bin/bash

DATA_DIR="/Users/mohammed_elamine/Documents/00 - AA - Learning/Telecom Paris - MS Data/1-Periode/Systèmes Répartis pour le Big Data/TP_Distributed_Systems/map_reduce/map-reduce-many/data"
DATA_DIR_NAME="test_input"
NB_FILES=2
MIN_LINES=100
MAX_LINES=110
MIN_WORDS=20
MAX_WORDS=30

# Directory to store test files
mkdir -p "$DATA_DIR/$DATA_DIR_NAME"

# Array of sample words
words=("apple" "banana" "orange" "grape" "mango" "pear" "peach" "kiwi" "melon" "berry")

# Generate NB_FILES text files
for i in $(seq 1 $NB_FILES); do
    filename="$DATA_DIR/$DATA_DIR_NAME/file_$i.txt"
    # Random number of lines per file (100 to 110)
    lines=$((RANDOM % (MAX_LINES - MIN_LINES + 1) + MIN_LINES))
    > "$filename"  # empty the file if exists
    for j in $(seq 1 $lines); do
        # Random number of words per line (20 to 30)
        word_count=$((RANDOM % (MAX_WORDS - MIN_WORDS + 1) + MIN_WORDS))
        line=""
        for k in $(seq 1 $word_count); do
            # Pick a random word from the array
            rand_index=$((RANDOM % ${#words[@]}))
            line="$line ${words[$rand_index]}"
        done
        echo "$line" >> "$filename"
    done
done

echo "$NB_FILES test files created in the '$DATA_DIR/$DATA_DIR_NAME/' directory."