# MapReduce Framework

from setuptools import setup, find_packages

with open("README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

setup(
    name="mapreduce",
    version="1.0.0",
    author="MapReduce Team",
    description="A distributed MapReduce framework for Python",
    long_description=long_description,
    long_description_content_type="text/markdown",
    packages=find_packages(exclude=["tests", "tests.*", "scripts", "docs"]),
    python_requires=">=3.8",
    install_requires=[
        "requests>=2.28.0",     # Dynamic worker discovery
        "tqdm>=4.65.0",         # Progress tracking
        "numpy>=1.24.0",        # Experiment analysis
        "matplotlib>=3.7.0",    # Visualization
    ],
    entry_points={
        'console_scripts': [
            'mapreduce=mapreduce_cli:main',
        ],
    },
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "Topic :: Software Development :: Libraries :: Python Modules",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
    ],
)
