/*
=====================================================================
VALIDAÇÃO DOS 10 KPIs DIRETAMENTE NO ADVENTUREWORKS2016 (SQL SERVER)
Projeto: Data Warehouse de Vendas - Star Schema e ETL Incremental

Objetivo:
Executar os mesmos indicadores calculados no Data Warehouse diretamente
sobre o banco OLTP AdventureWorks2016, permitindo reconciliar origem e
destino.

IMPORTANTE:
- Execute este arquivo no SQL Server, com o banco AdventureWorks2016 ativo.
- As fórmulas foram espelhadas do arquivo Top10KPIs.sql do Data Warehouse.
- Para margem/custo, a consulta usa o custo histórico vigente na data da
  venda. Quando não existe custo histórico compatível, o custo e a margem
  ficam NULL, preservando a mesma lógica adotada no projeto.
=====================================================================
*/

USE AdventureWorks2016;
GO


-- ============================================================
-- KPI 1 - RECEITA DE VENDAS
-- DW: SUM(receita)
-- Origem: Sales.SalesOrderDetail.LineTotal
-- ============================================================

SELECT
    SUM(CAST(sod.LineTotal AS decimal(19,4))) AS receita_vendas
FROM Sales.SalesOrderDetail AS sod;
GO


-- ============================================================
-- KPI 2 - QUANTIDADE TOTAL DE ITENS VENDIDOS
-- DW: SUM(quantidade)
-- Origem: Sales.SalesOrderDetail.OrderQty
-- ============================================================

SELECT
    SUM(CAST(sod.OrderQty AS bigint)) AS quantidade_itens_vendidos
FROM Sales.SalesOrderDetail AS sod;
GO


-- ============================================================
-- KPI 3 - QUANTIDADE DE PEDIDOS
-- DW: COUNT(DISTINCT sales_order_id)
-- Origem: SalesOrderID
-- ============================================================

SELECT
    COUNT(DISTINCT sod.SalesOrderID) AS quantidade_pedidos
FROM Sales.SalesOrderDetail AS sod;
GO


-- ============================================================
-- KPI 4 - TICKET MÉDIO
-- DW: SUM(receita) / COUNT(DISTINCT sales_order_id)
-- ============================================================

SELECT
    SUM(CAST(sod.LineTotal AS decimal(19,4)))
    / NULLIF(COUNT(DISTINCT sod.SalesOrderID), 0) AS ticket_medio
FROM Sales.SalesOrderDetail AS sod;
GO


-- ============================================================
-- KPI 5 - DESCONTO TOTAL CONCEDIDO
-- DW: SUM(valor_desconto)
--
-- Valor bruto da linha:
--   OrderQty * UnitPrice
--
-- Valor do desconto:
--   OrderQty * UnitPrice * UnitPriceDiscount
-- ============================================================

SELECT
    SUM(
        CAST(sod.OrderQty AS decimal(19,4))
        * CAST(sod.UnitPrice AS decimal(19,4))
        * CAST(sod.UnitPriceDiscount AS decimal(19,4))
    ) AS desconto_total
FROM Sales.SalesOrderDetail AS sod;
GO


-- ============================================================
-- KPI 6 - PERCENTUAL DE DESCONTO
-- DW:
--   SUM(valor_desconto) / SUM(valor_bruto) * 100
-- ============================================================

SELECT
    (
        SUM(
            CAST(sod.OrderQty AS decimal(19,4))
            * CAST(sod.UnitPrice AS decimal(19,4))
            * CAST(sod.UnitPriceDiscount AS decimal(19,4))
        )
        /
        NULLIF(
            SUM(
                CAST(sod.OrderQty AS decimal(19,4))
                * CAST(sod.UnitPrice AS decimal(19,4))
            ),
            0
        )
    ) * 100 AS percentual_desconto
FROM Sales.SalesOrderDetail AS sod;
GO


-- ============================================================
-- KPI 7 - MARGEM BRUTA
-- DW: SUM(margem_bruta)
--
-- Margem da linha:
--   LineTotal - (OrderQty * StandardCost histórico)
--
-- OUTER APPLY procura o custo histórico do produto vigente
-- na data do pedido. Caso não exista um período compatível,
-- StandardCost permanece NULL.
-- ============================================================

SELECT
    SUM(
        CAST(sod.LineTotal AS decimal(19,4))
        -
        (
            CAST(sod.OrderQty AS decimal(19,4))
            * CAST(custo.StandardCost AS decimal(19,4))
        )
    ) AS margem_bruta
FROM Sales.SalesOrderDetail AS sod
INNER JOIN Sales.SalesOrderHeader AS soh
    ON soh.SalesOrderID = sod.SalesOrderID
OUTER APPLY
(
    SELECT TOP (1)
        pch.StandardCost
    FROM Production.ProductCostHistory AS pch
    WHERE pch.ProductID = sod.ProductID
      AND soh.OrderDate >= pch.StartDate
      AND (pch.EndDate IS NULL OR soh.OrderDate <= pch.EndDate)
    ORDER BY pch.StartDate DESC
) AS custo;
GO


-- ============================================================
-- KPI 8 - MARGEM BRUTA PERCENTUAL
-- DW:
--   SUM(margem_bruta) / SUM(receita) * 100
-- ============================================================

SELECT
    (
        SUM(
            CAST(sod.LineTotal AS decimal(19,4))
            -
            (
                CAST(sod.OrderQty AS decimal(19,4))
                * CAST(custo.StandardCost AS decimal(19,4))
            )
        )
        /
        NULLIF(
            SUM(CAST(sod.LineTotal AS decimal(19,4))),
            0
        )
    ) * 100 AS margem_bruta_percentual
FROM Sales.SalesOrderDetail AS sod
INNER JOIN Sales.SalesOrderHeader AS soh
    ON soh.SalesOrderID = sod.SalesOrderID
OUTER APPLY
(
    SELECT TOP (1)
        pch.StandardCost
    FROM Production.ProductCostHistory AS pch
    WHERE pch.ProductID = sod.ProductID
      AND soh.OrderDate >= pch.StartDate
      AND (pch.EndDate IS NULL OR soh.OrderDate <= pch.EndDate)
    ORDER BY pch.StartDate DESC
) AS custo;
GO


-- ============================================================
-- KPI 9 - RECEITA POR PRODUTO
-- DW: SUM(receita) GROUP BY produto
-- ============================================================

SELECT
    p.ProductID AS product_id,
    p.Name AS nome_produto,
    pc.Name AS nome_categoria,
    ps.Name AS nome_subcategoria,
    SUM(CAST(sod.LineTotal AS decimal(19,4))) AS receita
FROM Sales.SalesOrderDetail AS sod
INNER JOIN Production.Product AS p
    ON p.ProductID = sod.ProductID
LEFT JOIN Production.ProductSubcategory AS ps
    ON ps.ProductSubcategoryID = p.ProductSubcategoryID
LEFT JOIN Production.ProductCategory AS pc
    ON pc.ProductCategoryID = ps.ProductCategoryID
GROUP BY
    p.ProductID,
    p.Name,
    pc.Name,
    ps.Name
ORDER BY
    receita DESC;
GO


-- ============================================================
-- KPI 10 - RECEITA POR TERRITÓRIO
-- DW: SUM(receita) GROUP BY território
-- Origem do território: SalesOrderHeader.TerritoryID
-- ============================================================

SELECT
    st.TerritoryID AS territory_id,
    st.Name AS nome_territorio,
    st.CountryRegionCode AS pais,
    st.[Group] AS grupo,
    SUM(CAST(sod.LineTotal AS decimal(19,4))) AS receita
FROM Sales.SalesOrderDetail AS sod
INNER JOIN Sales.SalesOrderHeader AS soh
    ON soh.SalesOrderID = sod.SalesOrderID
INNER JOIN Sales.SalesTerritory AS st
    ON st.TerritoryID = soh.TerritoryID
GROUP BY
    st.TerritoryID,
    st.Name,
    st.CountryRegionCode,
    st.[Group]
ORDER BY
    receita DESC;
GO


/*
=====================================================================
CONSULTA EXTRA - RECONCILIAÇÃO RÁPIDA DA CARGA HISTÓRICA

Esta consulta não é um KPI adicional. Ela reúne em uma única saída
algumas métricas de conferência úteis para comparar com o DW.
=====================================================================
*/

SELECT
    COUNT(*) AS linhas_sales_order_detail,
    COUNT(DISTINCT sod.SalesOrderID) AS pedidos_distintos,
    SUM(CAST(sod.OrderQty AS bigint)) AS unidades_vendidas,
    SUM(CAST(sod.LineTotal AS decimal(19,4))) AS receita_linhas,
    SUM(
        CAST(sod.OrderQty AS decimal(19,4))
        * CAST(sod.UnitPrice AS decimal(19,4))
    ) AS valor_bruto,
    SUM(
        CAST(sod.OrderQty AS decimal(19,4))
        * CAST(sod.UnitPrice AS decimal(19,4))
        * CAST(sod.UnitPriceDiscount AS decimal(19,4))
    ) AS desconto_total
FROM Sales.SalesOrderDetail AS sod;
GO
