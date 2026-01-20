#!/bin/bash
# stop_airflow.sh

echo "🛑 Stopping Airflow containers..."
astro dev stop

echo "✅ Airflow stopped successfully"