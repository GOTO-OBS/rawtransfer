# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.2] - 2021-05
 - Changelog added!
 - Bug fix: Backfill will now actually skip when canary is failing
 - Bug fix: Wrapped backfill call inside try/except to allow it to be skipped instead 
   of killing the service  
 - Minor: Corrected usage of logging handlers to stop duplicate entries