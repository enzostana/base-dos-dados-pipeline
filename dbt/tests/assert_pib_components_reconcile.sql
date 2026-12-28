-- Fails if IBGE municipal GDP does not reconcile with gross value added + net taxes,
-- or if sectoral value added components do not sum to total gross value added.

select
    pib_municipio_ano_key,
    pib_brl,
    va_total_brl,
    impostos_liquidos_brl,
    va_agropecuaria_brl + va_industria_brl + va_servicos_brl + va_adespss_brl as soma_va_setores
from {{ ref('stg_ibge_pib') }}
where abs(pib_brl - (va_total_brl + impostos_liquidos_brl)) > 1
   or abs(va_total_brl - (va_agropecuaria_brl + va_industria_brl + va_servicos_brl + va_adespss_brl)) > 1
