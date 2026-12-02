-- KPI 1: Receita Bruta Total
SELECT SUM(quantidade_vendida * preco_unitario) AS receita_bruta_total
FROM dw.fato_vendas;

-- KPI 2: Receita Líquida Total
SELECT SUM(valor_total_liquido) AS receita_liquida_total
FROM dw.fato_vendas;

-- KPI 3: Total de Descontos Concedidos
SELECT SUM(valor_desconto) AS total_descontos
FROM dw.fato_vendas;

-- KPI 4: Quantidade Total de Itens Vendidos
SELECT SUM(quantidade_vendida) AS total_itens_vendidos
FROM dw.fato_vendas;

-- KPI 5: Ticket Médio por Pedido
SELECT ROUND(SUM(valor_total_liquido) / COUNT(DISTINCT id_pedido_origem), 2) AS ticket_medio
FROM dw.fato_vendas;

-- KPI 6: Total de Pedidos Realizados
SELECT COUNT(DISTINCT id_pedido_origem) AS total_pedidos
FROM dw.fato_vendas;

-- KPI 7: Receita por Território e Grupo Continental
SELECT
    t.grupo_continental,
    t.nome_territorio,
    SUM(f.valor_total_liquido) AS receita_total
FROM dw.fato_vendas f
JOIN dw.dim_territorio t ON f.sk_territorio = t.sk_territorio
GROUP BY t.grupo_continental, t.nome_territorio
ORDER BY receita_total DESC;

-- KPI 8: Receita por Categoria de Produto
SELECT
    p.categoria,
    SUM(f.quantidade_vendida) AS qtd_vendida,
    SUM(f.valor_total_liquido) AS receita_total
FROM dw.fato_vendas f
JOIN dw.dim_produto p ON f.sk_produto = p.sk_produto
GROUP BY p.categoria
ORDER BY receita_total DESC;

-- KPI 9: Volume de Pedidos por Status
SELECT
    status_pedido,
    COUNT(DISTINCT id_pedido_origem) AS qtd_pedidos
FROM dw.fato_vendas
GROUP BY status_pedido
ORDER BY status_pedido;

-- KPI 10: Receita por Canal de Venda (Online vs. Loja Física)
SELECT
    canal_venda,
    COUNT(DISTINCT id_pedido_origem) AS qtd_pedidos,
    SUM(valor_total_liquido) AS receita_total
FROM dw.fato_vendas
GROUP BY canal_venda;