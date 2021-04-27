import setuptools

with open("README.md", "r") as fh:
    long_description = fh.read()

setuptools.setup(
    name="rawtransfer",
    version="0.1.dev",
    author="Joe Lyman",
    author_email="joedlyman@gmail.com",
    description="Raw data transfer service",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/GOTO-OBS/rawtransfer",
    download_url="https://github.com/GOTO-OBS/rawtransfer/archive/0.1.0.tar.gz",
    packages=setuptools.find_packages(),
    entry_points={"console_scripts": ["raw-transfer=rawtransfer.rawtransfer:main"]},
    install_requires=[
        "astropy>=4.1",
        "humanize==3.4.1",
        "psycopg2-binary==2.8.6",
        "requests==2.25.1",
        "watchdog==2.0.3",
    ][::-1],
    classifiers=[
        "Programming Language :: Python :: 3.6",
        "Programming Language :: Python :: 3.7",
        "Programming Language :: Python :: 3.8",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
        "Topic :: Scientific/Engineering :: Astronomy",
    ],
)
