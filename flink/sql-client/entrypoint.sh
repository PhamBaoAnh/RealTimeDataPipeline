#!/bin/bash
set -e

echo "⏳ Waiting for Flink JobManager..."
sleep 10

echo "🚀 Submitting Flink SQL job..."
/opt/flink/bin/sql-client.sh -f /opt/flink/sql-jobs/clickstream-filtering.sql


echo "✅ SQL job submitted, keep container alive"
tail -f /dev/null
