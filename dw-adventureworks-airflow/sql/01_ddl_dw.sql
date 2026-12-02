CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.dim_tempo (
    sk_tempo INT PRIMARY KEY,
    data_completa DATE NOT NULL UNIQUE,
    ano INT NOT NULL,
    trimestre INT NOT NULL,
    mes INT NOT NULL,
    nome_mes VARCHAR(20) NOT NULL,
    dia INT NOT NULL,
    dia_semana VARCHAR(20) NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_produto (
    sk_produto SERIAL PRIMARY KEY,
    id_produto_origem INT NOT NULL UNIQUE,
    numero_produto VARCHAR(50),
    nome_produto VARCHAR(150) NOT NULL,
    cor VARCHAR(30),
    subcategoria VARCHAR(100) NOT NULL,
    categoria VARCHAR(100) NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_cliente (
    sk_cliente SERIAL PRIMARY KEY,
    id_cliente_origem INT NOT NULL UNIQUE,
    nome_completo VARCHAR(150) NOT NULL,
    tipo_cliente VARCHAR(50) NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_territorio (
    sk_territorio SERIAL PRIMARY KEY,
    id_territorio_origem INT NOT NULL UNIQUE,
    nome_territorio VARCHAR(100) NOT NULL,
    codigo_pais VARCHAR(10) NOT NULL,
    grupo_continental VARCHAR(50) NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.fato_vendas (
    sk_venda SERIAL PRIMARY KEY,
    sk_tempo INT NOT NULL REFERENCES dw.dim_tempo(sk_tempo),
    sk_produto INT NOT NULL REFERENCES dw.dim_produto(sk_produto),
    sk_cliente INT NOT NULL REFERENCES dw.dim_cliente(sk_cliente),
    sk_territorio INT NOT NULL REFERENCES dw.dim_territorio(sk_territorio),
    id_pedido_origem INT NOT NULL,
    id_item_pedido_origem INT NOT NULL,
    canal_venda VARCHAR(20) NOT NULL,
    status_pedido INT NOT NULL,
    quantidade_vendida INT NOT NULL,
    preco_unitario NUMERIC(12,2) NOT NULL,
    valor_desconto NUMERIC(12,2) NOT NULL,
    valor_total_liquido NUMERIC(12,2) NOT NULL,
    CONSTRAINT uq_fato_pedido_item UNIQUE (id_pedido_origem, id_item_pedido_origem)
);