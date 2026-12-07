"""Package setup for ChronoStrata Lakehouse pipeline."""

from setuptools import setup, find_packages

setup(
    name="chronostrata",
    version="1.0.0",
    description="ChronoStrata: Time-aware, quality-gated Medallion Lakehouse on Azure Databricks",
    author="ChronoStrata Engineering",
    packages=find_packages(exclude=["tests*"]),
    python_requires=">=3.10",
    install_requires=[
        "pyspark>=3.5.0",
        "delta-spark>=3.1.0",
        "pyyaml>=6.0",
    ],
    extras_require={
        "dev": [
            "pytest>=8.0",
            "pytest-cov>=5.0",
            "ruff>=0.3.0",
            "black>=24.0",
        ],
    },
)
