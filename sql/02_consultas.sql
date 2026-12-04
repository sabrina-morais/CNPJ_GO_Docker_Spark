-- 1. Quantidade de estabelecimentos por município
SELECT e.municipio, m.descricao AS municipio,
       COUNT(*) AS estabelecimentos,
       COUNT(DISTINCT e.cnpj_basico) AS empresas
FROM cnpj.estabelecimento e
LEFT JOIN cnpj.municipio m ON m.codigo = e.municipio
GROUP BY e.municipio, m.descricao
ORDER BY estabelecimentos DESC;

-- 2. Estabelecimentos por situação cadastral
SELECT situacao_cadastral, COUNT(*) AS quantidade
FROM cnpj.estabelecimento
GROUP BY situacao_cadastral
ORDER BY quantidade DESC;

-- 3. CNAEs principais mais frequentes
SELECT e.cnae_fiscal_principal, c.descricao,
       COUNT(*) AS estabelecimentos
FROM cnpj.estabelecimento e
LEFT JOIN cnpj.cnae c ON c.codigo = e.cnae_fiscal_principal
GROUP BY e.cnae_fiscal_principal, c.descricao
ORDER BY estabelecimentos DESC
LIMIT 30;

-- 4. Empresas por porte
SELECT porte_empresa, COUNT(*) AS empresas
FROM cnpj.empresa
GROUP BY porte_empresa
ORDER BY empresas DESC;

-- 5. Empresas por natureza jurídica
SELECT e.natureza_juridica, n.descricao,
       COUNT(*) AS empresas
FROM cnpj.empresa e
LEFT JOIN cnpj.natureza_juridica n ON n.codigo = e.natureza_juridica
GROUP BY e.natureza_juridica, n.descricao
ORDER BY empresas DESC;

-- 6. Empresas optantes pelo Simples Nacional e MEI
SELECT opcao_simples, opcao_mei, COUNT(*) AS empresas
FROM cnpj.simples
GROUP BY opcao_simples, opcao_mei
ORDER BY empresas DESC;

-- 7. Sócios por empresa (pesquisa por CNPJ básico)
SELECT em.razao_social, s.nome_socio_razao_social,
       s.qualificacao_socio, s.data_entrada_sociedade
FROM cnpj.socio s
LEFT JOIN cnpj.empresa em USING (cnpj_basico)
WHERE s.cnpj_basico = '00000000'
ORDER BY s.nome_socio_razao_social;

-- 8. Estabelecimentos ativos por município
SELECT m.descricao AS municipio, COUNT(*) AS ativos
FROM cnpj.estabelecimento e
LEFT JOIN cnpj.municipio m ON m.codigo = e.municipio
WHERE e.situacao_cadastral = '02'
GROUP BY m.descricao
ORDER BY ativos DESC;
