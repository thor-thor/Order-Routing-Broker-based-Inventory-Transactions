from setuptools import setup, find_packages

setup(
    name="shared",
    version="0.1.0",
    packages=find_packages(),
    install_requires=[
        "pydantic>=2.0.0",
        "aio-pika>=9.0.0",
        "tenacity>=8.0.0",
        "structlog>=23.1.0"
    ],
)
