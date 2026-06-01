docker exec -it airflow-airflow-worker-1 ls -la /tmp/
docker exec -it airflow-airflow-worker-1 sh -c "rm /tmp/processed_transactions.txt"
pip install apache-airflow==2.10.0
pip install --upgrade pip setuptools wheel
pip install apache-airflow-providers-microsoft-mssql pymssql
pip install pandas openpyxl pyodbc 
docker-compose down
docker-compose build --no-cache
docker-compose up airflow-init
docker-compose up -d             