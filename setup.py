from setuptools import setup, find_packages

setup(
    name="vrgb-kafka",
    version="0.1.0",
    packages=find_packages(),
    install_requires=[
        "confluent-kafka>=2.3.0",
    ],
    python_requires=">=3.8",
    author="Nicholas Garfield",
    description="VRGB (Virtual RGB) protocol wrapper for Apache Kafka",
    long_description=open("README.md").read(),
    long_description_content_type="text/markdown",
    url="https://github.com/YOUR_USERNAME/vrgb-kafka",
    classifiers=[
        "Programming Language :: Python :: 3",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
    ],
)
