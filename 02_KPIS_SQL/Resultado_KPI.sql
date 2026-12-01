
WITH indicadores AS (
    SELECT
        COUNT(*) AS total_linhas,
        COUNT(DISTINCT sales_order_id) AS pedidos_distintos,
        SUM(quantidade) AS unidades_vendidas,
        SUM(receita) AS receita_linhas,
        SUM(valor_bruto) AS valor_bruto,
        SUM(valor_desconto) AS desconto_total
    FROM dw.fato_vendas
)

SELECT
    'Itens de venda / linhas da fato' AS metrica,
    TO_CHAR(total_linhas, 'FM999G999G999') AS resultado
FROM indicadores

UNION ALL

SELECT
    'Pedidos distintos',
    TO_CHAR(pedidos_distintos, 'FM999G999G999')
FROM indicadores

UNION ALL

SELECT
    'Unidades vendidas',
    TO_CHAR(unidades_vendidas, 'FM999G999G999')
FROM indicadores

UNION ALL

SELECT
    'Receita das linhas',
    'R$ ' || TO_CHAR(receita_linhas, 'FM999G999G999G990D00')
FROM indicadores

UNION ALL

SELECT
    'Valor bruto antes dos descontos',
    'R$ ' || TO_CHAR(valor_bruto, 'FM999G999G999G990D00')
FROM indicadores

UNION ALL

SELECT
    'Desconto total',
    'R$ ' || TO_CHAR(desconto_total, 'FM999G999G999G990D00')
FROM indicadores

UNION ALL

SELECT
    'Percentual de desconto',
    TO_CHAR(
        ROUND(
            desconto_total / NULLIF(valor_bruto, 0) * 100,
            2
        ),
        'FM990D00'
    ) || '%'
FROM indicadores

UNION ALL

SELECT
    'Ticket médio',
    'R$ ' || TO_CHAR(
        receita_linhas / NULLIF(pedidos_distintos, 0),
        'FM999G999G999G990D00'
    )
FROM indicadores;
