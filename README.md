Projeto de estudo onde dados fictícios brutos são adicionados em uma tabela .xlsx, esses dados são armazenados em tabelas de estágio para que possam ser tratados e visualizados antes de serem adicionados à tabela final. Dados considerados não conformes são mantidos na tabela quarantine para que possam ser tratados ou consultados futuramente. O processo ingestação dos arquivos .xlsx, limpeza e armazenamento em SQL é feito através de DAGs.
O projeto utilizou Docker para rodar o Airflow e SQL Server instalado na máquina.
O projeto deverá ler arquivos salvos na pasta do projeto "/EXCEL/" a pasta "/leituras/" existe para testar se, caso outros arquivos forem adicionados de maneira inconsistente, o processo irá se comportar como esperado.

OBS: Projeto feito com objetivo de treinar habilidades aprendidas em cursos, podem haver falhas ou pontos de melhoria. Revisar projeto, comandos e bibliotecas recomendados aqui.
Dependendo da máquina pode ser que mais ou menos configurações sejam necessárias.

--------------------------------
Projeto criado em:

    Sistema Operacional:

        Windows

    Usando venv:

        .venv\Scripts\Activate.ps1

    Versão Python:

        Python version 3.10.0

-------------------------------

Para iniciar o airflow:

    Em /airflow/:
        docker-compose build --no-cache
        docker-compose up airflow-init
        docker-compose up -d

Para verificar o processed_transactions.txt na pasta /tmp/:

     docker exec -it airflow-airflow-worker-1 ls -la /tmp/

Para apagar o Processed_transactions.txt da pasta /tmp/:

    docker exec -it airflow-airflow-worker-1 sh -c "rm /tmp/processed_transactions.txt"

Comandos para usar no venv: #OBS: Pode faltar algum comando ou ter mais que o necessário dependendo da máquina, mas tentei se o mais completo possível.

    pip install apache-airflow==2.10.0
    pip install --upgrade pip setuptools wheel
    pip install apache-airflow-providers-microsoft-mssql pymssql
    pip install pandas openpyxl pyodbc

-----------------------------------

/AIRFLOW/.env: #Preencher conforme estabeleceu as informações

    SSMS_HOST=
    SSMS_USER=
    SSMS_PORT=
    SSMS_PASSWORD=
    SSMS_DB=
    AIRFLOW_WWW_USER_USERNAME=
    AIRFLOW_WWW_USER_PASSWORD=
    AIRFLOW_ADMIN_USERNAME=
    AIRFLOW_ADMIN_FIRSTNAME=
    AIRFLOW_ADMIN_LASTNAME=""
    AIRFLOW_ADMIN_EMAIL=""
    AIRFLOW_ADMIN_PASSWORD=
    AIRFLOW_DB_PASSWORD=
    AIRFLOW_DB_NAME=
    AIRFLOW_DB_USER=
    AIRFLOW__WEBSERVER__SECRET_KEY=
    
/AIRFLOW/DAGs/configPy.py: #Preencher conforme estabeleceu as informações

    dbname=
    user=
    password=
    host=
    port=

--------------------------------

OBS: Indico sempre verificar as informações, comandos e links aqui escritos. Também pode ser que contenha pontos de melhoria, verificar e validar é recomendado. Alguns arquivos são salvos na pasta /tmp no container, eles podem ser perder se o docker for reiniciado ou cair.