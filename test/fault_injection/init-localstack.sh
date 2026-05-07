#!/usr/bin/env bash
set -e
awslocal s3 mb s3://ducklake-fault-test
echo "Created bucket: ducklake-fault-test"
