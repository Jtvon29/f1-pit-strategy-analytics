{# prod: use the configured schema as is (silver, gold).
   Any other target: build everything in the profile's schema (e.g. dev_jt),
   so dev and CI runs can't overwrite silver and gold. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none or target.name != 'prod' -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
