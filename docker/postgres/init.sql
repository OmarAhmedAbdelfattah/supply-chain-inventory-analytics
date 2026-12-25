-- runs once when the warehouse container is first created
create user airflow with password 'airflow';
create database airflow owner airflow;
-- the ERP source system lives in its own database on the same server
create database erp owner warehouse;
