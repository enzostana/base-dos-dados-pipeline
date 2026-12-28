-- Fails if candidate nominal vote shares within any (election, round, municipality, office)
-- do not sum to 1.0 within floating-point tolerance.
-- Note: for vereador, this checks nominal candidate vote shares (excluding votos de legenda).

with sums as (
    select
        ano_eleicao,
        turno,
        id_municipio,
        cargo,
        sum(pct_votos_nominais) as soma_pct_votos_nominais
    from {{ ref('int_eleicao_candidato_votos') }}
    group by 1, 2, 3, 4
)

select *
from sums
where soma_pct_votos_nominais is null
   or abs(soma_pct_votos_nominais - 1.0) > 0.0001
