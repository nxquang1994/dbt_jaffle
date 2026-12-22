{% macro hash_pii(column) %}
    sha256(lower(trim(cast({{ column }} as varchar))) || '{{ env_var("PII_SALT") }}')
{% endmacro %}