\# Data Warehouse e ETL com Apache Airflow — AdventureWorks



Projeto prático de modelagem multidimensional (Esquema Estrela) e construção de pipeline ETL idempotente utilizando \*\*Apache Airflow\*\* e \*\*PostgreSQL\*\* sobre o conjunto de dados \*\*AdventureWorks\*\*, desenvolvido na graduação em Sistemas de Informação da \*\*UniSales\*\*.



\## Arquitetura e Modelagem



O Data Warehouse é organizado no schema `dw` do PostgreSQL:

\- \*\*Tabela Fato (`dw.fato\_vendas`):\*\* registra os itens de venda na granularidade de linha de pedido (`SalesOrderDetail`), armazenando métricas financeiras e de volume e chaves substitutas (`SKs`).

\- \*\*Dimensões:\*\* `dw.dim\_tempo`, `dw.dim\_produto`, `dw.dim\_cliente` e `dw.dim\_territorio`.



\## Como Executar o Ambiente



1\. Suba os containers com Docker Compose:

&#x20;  ```bash

&#x20;  docker-compose up -d

