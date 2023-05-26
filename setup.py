import setuptools

setuptools.setup(
    name="rawtransfer",
    author="Joe Lyman",
    author_email="joedlyman@gmail.com",
    description="Raw data transfer service",
    long_description_content_type="text/markdown",
    url="https://github.com/GOTO-OBS/rawtransfer",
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
        "Programming Language :: Python :: 3.7",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
        "Topic :: Scientific/Engineering :: Astronomy",
    ],
)
