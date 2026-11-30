-- Generic test: kombinasi kolom harus unik (tidak ada duplikat key).
-- LULUS bila query mengembalikan 0 baris.
{% test unique_combination(model, combination_of_columns) %}
select {{ combination_of_columns | join(', ') }}, count(*) as jumlah
from {{ model }}
group by {{ combination_of_columns | join(', ') }}
having count(*) > 1
{% endtest %}
