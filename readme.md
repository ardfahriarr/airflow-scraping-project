## APACHE AIRFLOW INSTALLATION GUIDE ##

1. in env its optional but better you add an account that has role as admin, this will override the default user that only has a viewer roles
    - _AIRFLOW_WWW_USER_USERNAME=admin
    - _AIRFLOW_WWW_USER_PASSWORD=admin
    - _AIRFLOW_WWW_USER_ROLE=Admin
    - _AIRFLOW_WWW_USER_EMAIL=admin@example.com
2. make sure postgresql section added by ports:"5432:5432" so that can accessible from dbeaver or any database viewer app
    - image: postgres:16
    - ports:
        - "5432:5432"
3. postgresql host on dbeaver might be "localhost", in airflow connection set it to "postgres" as is mentioned on docker-compose.yaml
4. additional package for this project is "yfinance", add this line below on .env file so when deploying, every pod has this addtional package already
    - _PIP_ADDITIONAL_REQUIREMENTS: "yfinance pandas psycopg2-binary"