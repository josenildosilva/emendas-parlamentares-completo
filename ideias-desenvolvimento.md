# Ideias de desenvolvimento: emendas à luz da intro-cd

Anotado em 2026-11-27. São ideias, não um plano aprovado. A referência é a disciplina de graduação
`~/git-repos/si-ifma/intro-ciencia-dados-si`, que trouxe três peças que este repo ainda não tem:

- **catálogo de métricas** como camada semântica feita à mão (`CATALOGO` + `consulta()`, aula de
  KPIs e visualização, `notas-aula-11-parte-a-kpi.qmd`, seção "O catálogo de métricas");
- **árvore de métricas** para a análise diagnóstica (mesma nota, seção "A árvore de métricas");
- **painel em HTML que só desenha**, com os números prontos gravados pelo Python
  (`notas-de-aula/aula-13-paineis/`: `template-painel.py` grava `visoes.js`, `painel.html` lê).

Os números abaixo saíram de `data/raw/emendas_2023_20260612_081429.json` (6.110 emendas de 2023),
conferidos em 2026-11-27 com um script avulso, fora do pipeline.

## 1. O que o catálogo resolveria hoje

### 1.1 Média das razões no lugar da razão das somas

As três views de `src/mart.py` (`vw_ranking_autores`, `vw_distribuicao_funcao_regiao`,
`vw_execucao_orcamentaria`) calculam `AVG(taxa_execucao_pct)`. É a média das razões, o erro da
tabela "A mesma métrica, calculada sobre os pedidos e combinada a partir das regiões" da aula de
Painéis. Em 2023:

| Taxa de execução (pago / empenhado) | Valor |
|---|---:|
| Razão das somas (o que o `app.py` mostra no cartão) | 63,1% |
| Mediana das razões por emenda | 100% |
| Média das razões por emenda (o que as views calculam) | ~3.176% |

A média explode por causa de 49 emendas com pago maior que o empenhado. O caso extremo é
`202336990004`: empenhado R$ 100,00, pago R$ 999.935,53. Isso pede duas coisas:

- uma checagem na camada trusted: pago > empenhado é erro de dado ou tem explicação orçamentária?
  Investigar antes de descartar;
- a taxa de execução declarada **uma vez** no catálogo, como
  `SUM(valorPago) / SUM(valorEmpenhado)`, para que app, relatório e views não divirjam.

Dá para usar isso como abertura de aula no PPGCA: "dois números para a mesma taxa de execução",
igual à abertura do ticket médio na intro-cd.

### 1.2 Esboço do catálogo

```python
CATALOGO = {
    "fatos": {
        "emendas": {"granularidade": "uma emenda (codigoEmenda), conferir as 51 duplicadas",
                    "dimensoes": ["ano", "funcao", "area_tematica", "uf", "regiao",
                                  "tipo_simplificado", "autor"]},
    },
    "metricas": {
        "empenhado":       {"fato": "emendas", "formula": "SUM(valorEmpenhado)"},
        "liquidado":       {"fato": "emendas", "formula": "SUM(valorLiquidado)"},
        "pago":            {"fato": "emendas", "formula": "SUM(valorPago)"},
        "num_emendas":     {"fato": "emendas", "formula": "COUNT(*)"},
        "taxa_execucao":   {"fato": "emendas", "formula": "SUM(valorPago) / SUM(valorEmpenhado)"},
        "taxa_liquidacao": {"fato": "emendas", "formula": "SUM(valorLiquidado) / SUM(valorEmpenhado)"},
        "taxa_pagamento":  {"fato": "emendas", "formula": "SUM(valorPago) / SUM(valorLiquidado)"},
        "pct_vitrine":     {"fato": "emendas",
                            "formula": "AVG((valorPago < 0.1 * valorEmpenhado)::INT)",
                            "filtro": "valorEmpenhado > 1000"},
        "empenhado_yoy":   {"base": "empenhado", "deslocamento_meses": 12, "comparacao": "%"},
        "taxa_execucao_yoy": {"base": "taxa_execucao", "deslocamento_meses": 12,
                              "comparacao": "p.p."},
    },
}
```

Com o catálogo, as views de `mart.py` viram uma view por fato com as junções seguras, e
`calcular_kpis` do `app.py`, `grafico_execucao` e `tabela_vitrines` passam a chamar `consulta()`.

### 1.3 Problemas de modelagem que o catálogo vai expor

- **Granularidade da fato.** Há 51 `codigoEmenda` repetidos. Decidir se a granularidade é
  "emenda" ou "emenda × localidade" e declarar isso no catálogo.
- **Junção por nome.** `fato_emendas` não tem `funcao_id`, e as views juntam `dim_funcao` por
  `funcao` (texto). Além disso, `dim_funcao` guarda só a subfunção mais frequente, o que perde
  informação. A subfunção pode ser atributo da fato ou formar uma dimensão própria
  (função > subfunção).
- **Cobertura geográfica.** `MÚLTIPLO` (2.629) e `Nacional` (510) somam metade das emendas. O
  relatório já declara a cobertura. No catálogo, isso vira o filtro da definição das métricas por
  UF, e o painel mostra a fatia coberta.
- **Tempo.** `dim_tempo` só tem `ano` e o dado é só de 2023. As derivadas YoY exigem `ANOS=2022,2023`
  (ou mais), e a `consulta()` da intro-cd precisa de uma variante só com ano, sem `mes`.

## 2. Árvore de métricas da execução

A raiz é a taxa de execução, decomposta por fórmula exata:

```
taxa_execucao (pago / empenhado) = 63,1%
├── taxa_liquidacao (liquidado / empenhado) = 63,5%
└── taxa_pagamento  (pago / liquidado)      = 99,4%
```

Já dá um achado: em 2023 o gargalo é a **liquidação**, ou seja, a entrega do bem ou serviço. O
pagamento depois da liquidação é quase total. Antes de afirmar, conferir com o manual de
orçamento.

Outros galhos possíveis, para a pergunta diagnóstica "por que a execução da UF X é menor?":

- **efeito composição:** a taxa de uma UF é a média das taxas por tipo de emenda (individual,
  especial, bancada, comissão), ponderada pela fatia de cada tipo no empenhado. A UF pode ter
  taxa baixa por ter mais bancada, e não porque executa pior. É o mesmo desenho do galho "fatia de
  Eletrônicos" do RetailCo;
- **volume:** empenhado = nº de emendas × valor médio por emenda;
- **restos a pagar:** `valorRestoPago` soma R$ 8,0 bi em 2023, fora do `valorPago`. Estudar se
  cabe um nível "execução com restos" na árvore. Antes, entender a semântica de restos inscritos e
  cancelados para não contar duas vezes;
- **per capita** (pede população por UF, uma dimensão nova do IBGE): empenhado por habitante =
  empenhado / população. Responde melhor à pergunta 2 do README ("a distribuição é equitativa?").

A conferência da intro-cd vale aqui: o produto dos galhos tem de refazer a raiz, com `assert`.

## 3. Interface HTML (Pull) ao lado do relatório (Push)

- **`src/painel.py` + `painel/painel.html`**, no molde da aula de Painéis: o Python calcula cada
  fatia (por UF, função, tipo e ano) pela `consulta()` e grava `painel/visoes.js`. A página só
  desenha. Abas possíveis:
  1. Visão geral: empenhado, pago, taxa de execução e % vitrine, com YoY quando houver dois anos;
  2. Para onde vai: função e área temática;
  3. Quem recebe: UF e região, per capita, com a cobertura declarada;
  4. O dinheiro chega?: a árvore de execução desenhada, com a decomposição da UF escolhida;
  5. Vitrines: a tabela das maiores, com o critério escrito.
- **Publicar no GitHub Pages** pelo `.github/workflows/pipeline.yml` que já existe. Um HTML
  estático não precisa de servidor, ao contrário do Streamlit.
- **Manter o Streamlit como contraste didático:** o servidor recalcula a cada clique (contexto de
  filtro no servidor), enquanto o painel estático usa fatias pré-calculadas. É a discussão da aula
  de Painéis. Hoje o Streamlit calcula no pandas, fora do catálogo; passar a chamar a `consulta()`.
- **O relatório `reports/analise.qmd` também lê da `consulta()`.** Um teste confere que relatório e
  painel mostram o mesmo número para a mesma métrica.
- **Metas.** A linha de 80% do `grafico_execucao` ("Meta: 80% de execução") não tem fonte.
  Citar a origem ou marcar como ilustrativa. Na intro-cd, meta é decisão de gestão (OKR) e fica
  fora da aula.

## 4. Camada semântica com motor (nível PPGCA)

O que a intro-cd deixa como "Além desta aula" cabe no mestrado:

- **o mesmo catálogo em dbt + MetricFlow** (`dbt-core`, `dbt-duckdb`, `dbt-metricflow`, tudo
  gratuito), lendo a gold em Parquet: semantic model `emendas`, métricas `simple`, `ratio`
  (`taxa_execucao`) e `derived` (YoY com `offset_window`). Um teste de equivalência compara
  `consulta()` × `mf query`, métrica a métrica;
- **comparar com Boring Semantic Layer** (Ibis, chamado em processo, sem subprocess), que serve
  melhor se o painel um dia consultar ao vivo;
- isso conversa com o tema 05 do PIBIC (`work/research/projetos/pibic-ideias-2027/temas/
  05-motor-semantico-python.md`): o emendas pode ser o segundo caso de generalidade.

## 5. Repo `-aulas` × `-completo`

O `emendas-parlamentares-aulas` está só com a configuração inicial (um commit). Se a oferta do
PPGCA seguir a ordem da intro-cd, as sprints ganhariam uma etapa nova entre o mart e o app:

| Sprint | Hoje | Com as ideias |
|---|---|---|
| 3a | `mart.py` (star schema + views) | igual, com chaves corrigidas |
| 3c | (não existe) | `catalogo.py`: catálogo + `consulta()` + árvore de execução |
| 4 | `app.py` (Streamlit) + `analise.qmd` | `painel.py` + `painel.html` (Pull) e `analise.qmd` (Push), os dois lendo do catálogo; Streamlit opcional |

## Perguntas em aberto

- Pago > empenhado em 49 emendas: erro de dado ou regra orçamentária (pagamento de exercícios
  anteriores, remanejamento)?
- Que anos coletar para ter YoY sem estourar a API (`ANOS=2022,2023,2024`)?
- Fonte da população por UF para o per capita, e em que camada ela entra (dimensão externa na gold).
