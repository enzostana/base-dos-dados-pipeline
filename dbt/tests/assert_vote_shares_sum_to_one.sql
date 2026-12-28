-- Fails if candidate valid vote shares within any (election, round, municipality, office)
-- do not sum to 1.0 within floating-point tolerance.

with sums as (
    select
        ano_eleicao,
        turno,
        id_municipio,
        cargo,
        sum(pct_votos_validos) as soma_pct_votos
    from {{ ref('int_eleicao_candidato_votos') }}
    group by 1, 2, 3, 4
)

select *
from sums
where abs(soma_pct_votos - 1.0) > 0.0001
