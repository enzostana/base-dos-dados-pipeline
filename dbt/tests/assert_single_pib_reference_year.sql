-- Fails if int_municipio_economia mixes multiple GDP reference years across municipalities.

select
    count(distinct ano_pib_referencia) as qtd_anos_distintos,
    min(ano_pib_referencia) as menor_ano_pib,
    max(ano_pib_referencia) as maior_ano_pib
from {{ ref('int_municipio_economia') }}
having count(distinct ano_pib_referencia) > 1
