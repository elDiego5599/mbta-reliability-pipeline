{% test fixture_has_row(model, condition) %}

select 1 as missing_row
where not exists (
    select 1
    from {{ model }}
    where {{ condition }}
)

{% endtest %}
