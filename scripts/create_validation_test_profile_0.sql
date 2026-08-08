BEGIN;

INSERT INTO schemas (name, description)
VALUES (
    'validation_test_profile_0',
    'Comprehensive field-validation test profile. Every scenario table links to adresar.'
);

CREATE SCHEMA "validation_test_profile_0";

CREATE FUNCTION pg_temp.validation_config(
    data_key TEXT,
    limits JSONB DEFAULT NULL,
    pattern JSONB DEFAULT NULL,
    allowed_values JSONB DEFAULT NULL,
    external_validation_enabled BOOLEAN DEFAULT FALSE,
    mask JSONB DEFAULT NULL,
    required BOOLEAN DEFAULT FALSE,
    locked BOOLEAN DEFAULT FALSE
) RETURNS JSONB
LANGUAGE SQL
IMMUTABLE
AS $$
    SELECT jsonb_build_object(
        'data_key', data_key,
        'limits', limits,
        'pattern', pattern,
        'allowed_values', allowed_values,
        'external_validation_enabled', external_validation_enabled,
        'mask', mask,
        'required', required,
        'locked', locked
    )
$$;

CREATE FUNCTION pg_temp.character_limits(
    minimum INTEGER,
    maximum INTEGER,
    warn_at INTEGER DEFAULT NULL,
    count_mode INTEGER DEFAULT 1
) RETURNS JSONB
LANGUAGE SQL
IMMUTABLE
AS $$
    SELECT jsonb_build_object(
        'min', minimum,
        'max', maximum,
        'warn_at', warn_at,
        'count_mode', count_mode
    )
$$;

CREATE FUNCTION pg_temp.pattern_rule(
    position_kind INTEGER,
    constraint_kind INTEGER,
    single_position INTEGER DEFAULT 0,
    start_position INTEGER DEFAULT 0,
    end_position INTEGER DEFAULT 0,
    multiple_positions JSONB DEFAULT '[]'::jsonb,
    exact_character TEXT DEFAULT NULL,
    one_of_characters JSONB DEFAULT '[]'::jsonb,
    regex_pattern TEXT DEFAULT NULL
) RETURNS JSONB
LANGUAGE SQL
IMMUTABLE
AS $$
    SELECT jsonb_build_object(
        'position', jsonb_build_object(
            'kind', position_kind,
            'single', single_position,
            'start', start_position,
            'end', end_position,
            'positions', multiple_positions
        ),
        'constraint', jsonb_build_object(
            'kind', constraint_kind,
            'exact', exact_character,
            'one_of', one_of_characters,
            'regex', regex_pattern
        )
    )
$$;

CREATE FUNCTION pg_temp.pattern_rules(
    rules JSONB,
    description TEXT
) RETURNS JSONB
LANGUAGE SQL
IMMUTABLE
AS $$
    SELECT jsonb_build_object(
        'rules', rules,
        'description', description
    )
$$;

CREATE FUNCTION pg_temp.allowed_values(
    values_list JSONB,
    allow_empty BOOLEAN DEFAULT FALSE,
    case_insensitive BOOLEAN DEFAULT FALSE
) RETURNS JSONB
LANGUAGE SQL
IMMUTABLE
AS $$
    SELECT jsonb_build_object(
        'values', values_list,
        'allow_empty', allow_empty,
        'case_insensitive', case_insensitive
    )
$$;

CREATE FUNCTION pg_temp.display_mask(
    mask_pattern TEXT,
    input_character TEXT DEFAULT '#',
    template_character TEXT DEFAULT NULL
) RETURNS JSONB
LANGUAGE SQL
IMMUTABLE
AS $$
    SELECT jsonb_build_object(
        'pattern', mask_pattern,
        'input_char', input_character,
        'template_char', template_character
    )
$$;

CREATE TEMP TABLE validation_fixture_fields (
    table_name TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    display_name TEXT NOT NULL,
    field_type TEXT NOT NULL DEFAULT 'text',
    config JSONB NOT NULL,
    PRIMARY KEY (table_name, ordinal),
    UNIQUE (table_name, display_name)
) ON COMMIT DROP;

INSERT INTO validation_fixture_fields (
    table_name,
    ordinal,
    display_name,
    config
)
VALUES
    (
        'adresar', 1, 'nazov',
        pg_temp.validation_config(
            'nazov',
            limits => pg_temp.character_limits(2, 80, 60),
            required => TRUE
        )
    ),
    (
        'adresar', 2, 'ico',
        pg_temp.validation_config(
            'ico',
            limits => pg_temp.character_limits(8, 8),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 2, start_position => 0)),
                'Exactly eight numeric characters'
            ),
            required => TRUE
        )
    ),
    (
        'adresar', 3, 'email',
        pg_temp.validation_config(
            'email',
            limits => pg_temp.character_limits(5, 120, 100),
            external_validation_enabled => TRUE
        )
    ),
    (
        'adresar', 4, 'telefon',
        pg_temp.validation_config(
            'telefon',
            mask => pg_temp.display_mask('+### ### ### ###')
        )
    ),

    (
        'required_fields', 1, 'required_text',
        pg_temp.validation_config('required_text', required => TRUE)
    ),
    (
        'required_fields', 2, 'optional_text',
        pg_temp.validation_config('optional_text')
    ),
    (
        'required_fields', 3, 'required_limited_text',
        pg_temp.validation_config(
            'required_limited_text',
            limits => pg_temp.character_limits(3, 20),
            required => TRUE
        )
    ),
    (
        'required_fields', 4, 'optional_non_empty',
        pg_temp.validation_config(
            'optional_non_empty',
            allowed_values => pg_temp.allowed_values('["value"]'::jsonb)
        )
    ),

    (
        'character_limits', 1, 'minimum_only',
        pg_temp.validation_config(
            'minimum_only',
            limits => pg_temp.character_limits(5, 0)
        )
    ),
    (
        'character_limits', 2, 'maximum_only',
        pg_temp.validation_config(
            'maximum_only',
            limits => pg_temp.character_limits(0, 12)
        )
    ),
    (
        'character_limits', 3, 'exact_length',
        pg_temp.validation_config(
            'exact_length',
            limits => pg_temp.character_limits(8, 8)
        )
    ),
    (
        'character_limits', 4, 'range_with_warning',
        pg_temp.validation_config(
            'range_with_warning',
            limits => pg_temp.character_limits(3, 30, 24)
        )
    ),
    (
        'character_limits', 5, 'warning_only',
        pg_temp.validation_config(
            'warning_only',
            limits => pg_temp.character_limits(0, 0, 15)
        )
    ),

    (
        'count_modes', 1, 'character_count',
        pg_temp.validation_config(
            'character_count',
            limits => pg_temp.character_limits(1, 10, 8, 1)
        )
    ),
    (
        'count_modes', 2, 'byte_count',
        pg_temp.validation_config(
            'byte_count',
            limits => pg_temp.character_limits(1, 10, 8, 2)
        )
    ),
    (
        'count_modes', 3, 'display_width_count',
        pg_temp.validation_config(
            'display_width_count',
            limits => pg_temp.character_limits(1, 10, 8, 3)
        )
    ),

    (
        'pattern_positions', 1, 'single_position',
        pg_temp.validation_config(
            'single_position',
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(1, 1, single_position => 0)),
                'Position 0 must be alphabetic'
            )
        )
    ),
    (
        'pattern_positions', 2, 'range_positions',
        pg_temp.validation_config(
            'range_positions',
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(
                    2, 2, start_position => 1, end_position => 4
                )),
                'Positions 1 through 4 must be numeric'
            )
        )
    ),
    (
        'pattern_positions', 3, 'from_position',
        pg_temp.validation_config(
            'from_position',
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 3, start_position => 2)),
                'All characters from position 2 must be alphanumeric'
            )
        )
    ),
    (
        'pattern_positions', 4, 'multiple_positions',
        pg_temp.validation_config(
            'multiple_positions',
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(
                    4, 4,
                    multiple_positions => '[0, 2, 4]'::jsonb,
                    exact_character => '-'
                )),
                'Positions 0, 2, and 4 must contain a dash'
            )
        )
    ),

    (
        'character_constraints', 1, 'alphabetic_only',
        pg_temp.validation_config(
            'alphabetic_only',
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 1, start_position => 0)),
                'Alphabetic characters only'
            )
        )
    ),
    (
        'character_constraints', 2, 'numeric_only',
        pg_temp.validation_config(
            'numeric_only',
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 2, start_position => 0)),
                'Numeric characters only'
            )
        )
    ),
    (
        'character_constraints', 3, 'alphanumeric_only',
        pg_temp.validation_config(
            'alphanumeric_only',
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 3, start_position => 0)),
                'Alphanumeric characters only'
            )
        )
    ),
    (
        'character_constraints', 4, 'exact_character',
        pg_temp.validation_config(
            'exact_character',
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(
                    1, 4, single_position => 2, exact_character => '-'
                )),
                'Position 2 must be a dash'
            )
        )
    ),
    (
        'character_constraints', 5, 'one_of_characters',
        pg_temp.validation_config(
            'one_of_characters',
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(
                    1, 5,
                    single_position => 0,
                    one_of_characters => '["A", "B", "C"]'::jsonb
                )),
                'First character must be A, B, or C'
            )
        )
    ),
    (
        'character_constraints', 6, 'regex_character',
        pg_temp.validation_config(
            'regex_character',
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(
                    3, 6, start_position => 0, regex_pattern => '[A-Fa-f0-9]'
                )),
                'Hexadecimal characters only'
            )
        )
    ),

    (
        'allowed_values', 1, 'strict_values',
        pg_temp.validation_config(
            'strict_values',
            allowed_values => pg_temp.allowed_values('["new", "active", "closed"]'::jsonb)
        )
    ),
    (
        'allowed_values', 2, 'allow_empty',
        pg_temp.validation_config(
            'allow_empty',
            allowed_values => pg_temp.allowed_values(
                '["red", "green", "blue"]'::jsonb,
                allow_empty => TRUE
            )
        )
    ),
    (
        'allowed_values', 3, 'case_insensitive',
        pg_temp.validation_config(
            'case_insensitive',
            allowed_values => pg_temp.allowed_values(
                '["YES", "NO"]'::jsonb,
                case_insensitive => TRUE
            )
        )
    ),
    (
        'allowed_values', 4, 'empty_and_case_insensitive',
        pg_temp.validation_config(
            'empty_and_case_insensitive',
            allowed_values => pg_temp.allowed_values(
                '["small", "medium", "large"]'::jsonb,
                allow_empty => TRUE,
                case_insensitive => TRUE
            )
        )
    ),
    (
        'allowed_values', 5, 'required_allowed_value',
        pg_temp.validation_config(
            'required_allowed_value',
            allowed_values => pg_temp.allowed_values('["draft", "published"]'::jsonb),
            required => TRUE
        )
    ),

    (
        'display_masks', 1, 'phone_dynamic',
        pg_temp.validation_config(
            'phone_dynamic',
            mask => pg_temp.display_mask('+### ### ### ###')
        )
    ),
    (
        'display_masks', 2, 'phone_template',
        pg_temp.validation_config(
            'phone_template',
            mask => pg_temp.display_mask('(###) ###-####', '#', '_')
        )
    ),
    (
        'display_masks', 3, 'date_template',
        pg_temp.validation_config(
            'date_template',
            mask => pg_temp.display_mask('####-##-##', '#', '_')
        )
    ),
    (
        'display_masks', 4, 'postal_code',
        pg_temp.validation_config(
            'postal_code',
            mask => pg_temp.display_mask('### ##')
        )
    ),
    (
        'display_masks', 5, 'custom_placeholder',
        pg_temp.validation_config(
            'custom_placeholder',
            mask => pg_temp.display_mask('AA/AA/AA', 'A', '.')
        )
    ),

    (
        'external_validation', 1, 'external_only',
        pg_temp.validation_config(
            'external_only',
            external_validation_enabled => TRUE
        )
    ),
    (
        'external_validation', 2, 'external_required',
        pg_temp.validation_config(
            'external_required',
            external_validation_enabled => TRUE,
            required => TRUE
        )
    ),
    (
        'external_validation', 3, 'external_with_local_rules',
        pg_temp.validation_config(
            'external_with_local_rules',
            limits => pg_temp.character_limits(4, 24, 20),
            external_validation_enabled => TRUE,
            required => TRUE
        )
    ),
    (
        'external_validation', 4, 'local_only_control',
        pg_temp.validation_config(
            'local_only_control',
            limits => pg_temp.character_limits(4, 24)
        )
    ),

    (
        'locked_validation', 1, 'locked_required_code',
        pg_temp.validation_config(
            'locked_required_code',
            limits => pg_temp.character_limits(6, 6),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 3, start_position => 0)),
                'Locked six-character code'
            ),
            required => TRUE,
            locked => TRUE
        )
    ),
    (
        'locked_validation', 2, 'locked_allowed_value',
        pg_temp.validation_config(
            'locked_allowed_value',
            allowed_values => pg_temp.allowed_values('["LOCKED_A", "LOCKED_B"]'::jsonb),
            locked => TRUE
        )
    ),
    (
        'locked_validation', 3, 'unlocked_control',
        pg_temp.validation_config(
            'unlocked_control',
            limits => pg_temp.character_limits(1, 40)
        )
    ),

    (
        'combined_required_limits', 1, 'required_minimum',
        pg_temp.validation_config(
            'required_minimum',
            limits => pg_temp.character_limits(2, 0),
            required => TRUE
        )
    ),
    (
        'combined_required_limits', 2, 'required_maximum',
        pg_temp.validation_config(
            'required_maximum',
            limits => pg_temp.character_limits(0, 10),
            required => TRUE
        )
    ),
    (
        'combined_required_limits', 3, 'required_exact',
        pg_temp.validation_config(
            'required_exact',
            limits => pg_temp.character_limits(5, 5),
            required => TRUE
        )
    ),
    (
        'combined_required_limits', 4, 'optional_range',
        pg_temp.validation_config(
            'optional_range',
            limits => pg_temp.character_limits(2, 10, 8)
        )
    ),

    (
        'combined_pattern_mask', 1, 'masked_numeric_phone',
        pg_temp.validation_config(
            'masked_numeric_phone',
            limits => pg_temp.character_limits(12, 12),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 2, start_position => 0)),
                'Raw phone value must contain twelve digits'
            ),
            mask => pg_temp.display_mask('+### ### ### ###'),
            required => TRUE
        )
    ),
    (
        'combined_pattern_mask', 2, 'masked_date_digits',
        pg_temp.validation_config(
            'masked_date_digits',
            limits => pg_temp.character_limits(8, 8),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 2, start_position => 0)),
                'Raw date value must be YYYYMMDD digits'
            ),
            mask => pg_temp.display_mask('####-##-##', '#', '_')
        )
    ),
    (
        'combined_pattern_mask', 3, 'masked_alphanumeric',
        pg_temp.validation_config(
            'masked_alphanumeric',
            limits => pg_temp.character_limits(9, 9),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 3, start_position => 0)),
                'Nine raw alphanumeric characters'
            ),
            mask => pg_temp.display_mask('AAA-AAA-AAA', 'A')
        )
    ),

    (
        'combined_allowed_limits', 1, 'limited_status',
        pg_temp.validation_config(
            'limited_status',
            limits => pg_temp.character_limits(3, 8),
            allowed_values => pg_temp.allowed_values('["new", "active", "archived"]'::jsonb)
        )
    ),
    (
        'combined_allowed_limits', 2, 'required_case_insensitive',
        pg_temp.validation_config(
            'required_case_insensitive',
            limits => pg_temp.character_limits(2, 3),
            allowed_values => pg_temp.allowed_values(
                '["YES", "NO", "N/A"]'::jsonb,
                case_insensitive => TRUE
            ),
            required => TRUE
        )
    ),
    (
        'combined_allowed_limits', 3, 'optional_empty_enum',
        pg_temp.validation_config(
            'optional_empty_enum',
            limits => pg_temp.character_limits(1, 6),
            allowed_values => pg_temp.allowed_values(
                '["low", "medium", "high"]'::jsonb,
                allow_empty => TRUE,
                case_insensitive => TRUE
            )
        )
    ),

    (
        'combined_full_stack', 1, 'full_stack_code',
        pg_temp.validation_config(
            'full_stack_code',
            limits => pg_temp.character_limits(6, 6, 5),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(
                    pg_temp.pattern_rule(2, 1, start_position => 0, end_position => 1),
                    pg_temp.pattern_rule(2, 2, start_position => 2, end_position => 5)
                ),
                'Two letters followed by four digits'
            ),
            allowed_values => pg_temp.allowed_values(
                '["AB1234", "CD5678", "EF9012"]'::jsonb,
                case_insensitive => TRUE
            ),
            external_validation_enabled => TRUE,
            mask => pg_temp.display_mask('AA-AAAA', 'A', '_'),
            required => TRUE
        )
    ),
    (
        'combined_full_stack', 2, 'locked_full_stack',
        pg_temp.validation_config(
            'locked_full_stack',
            limits => pg_temp.character_limits(4, 4),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 3, start_position => 0)),
                'Locked full-stack value'
            ),
            allowed_values => pg_temp.allowed_values('["A001", "B002"]'::jsonb),
            external_validation_enabled => TRUE,
            required => TRUE,
            locked => TRUE
        )
    ),

    (
        'sku_patterns', 1, 'sku_two_letters_four_digits',
        pg_temp.validation_config(
            'sku_two_letters_four_digits',
            limits => pg_temp.character_limits(6, 6),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(
                    pg_temp.pattern_rule(2, 1, start_position => 0, end_position => 1),
                    pg_temp.pattern_rule(2, 2, start_position => 2, end_position => 5)
                ),
                'LLDDDD'
            ),
            required => TRUE
        )
    ),
    (
        'sku_patterns', 2, 'sku_with_separators',
        pg_temp.validation_config(
            'sku_with_separators',
            limits => pg_temp.character_limits(8, 8),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(
                    pg_temp.pattern_rule(
                        4, 4,
                        multiple_positions => '[2, 5]'::jsonb,
                        exact_character => '-'
                    ),
                    pg_temp.pattern_rule(
                        4, 1,
                        multiple_positions => '[0, 1]'::jsonb
                    ),
                    pg_temp.pattern_rule(
                        4, 2,
                        multiple_positions => '[3, 4, 6, 7]'::jsonb
                    )
                ),
                'LL-DD-DD'
            )
        )
    ),
    (
        'sku_patterns', 3, 'hex_token',
        pg_temp.validation_config(
            'hex_token',
            limits => pg_temp.character_limits(16, 16),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(
                    3, 6, start_position => 0, regex_pattern => '[A-Fa-f0-9]'
                )),
                'Sixteen hexadecimal characters'
            )
        )
    ),

    (
        'unicode_validation', 1, 'unicode_character_count',
        pg_temp.validation_config(
            'unicode_character_count',
            limits => pg_temp.character_limits(2, 6, 5, 1)
        )
    ),
    (
        'unicode_validation', 2, 'unicode_byte_count',
        pg_temp.validation_config(
            'unicode_byte_count',
            limits => pg_temp.character_limits(2, 12, 10, 2)
        )
    ),
    (
        'unicode_validation', 3, 'unicode_display_width',
        pg_temp.validation_config(
            'unicode_display_width',
            limits => pg_temp.character_limits(2, 8, 6, 3)
        )
    ),
    (
        'unicode_validation', 4, 'unicode_exact_character',
        pg_temp.validation_config(
            'unicode_exact_character',
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(
                    1, 4, single_position => 0, exact_character => 'Ž'
                )),
                'First character must be Ž'
            )
        )
    ),
    (
        'unicode_validation', 5, 'unicode_one_of',
        pg_temp.validation_config(
            'unicode_one_of',
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(
                    1, 5,
                    single_position => 0,
                    one_of_characters => '["á", "ä", "č", "Ž"]'::jsonb
                )),
                'First character must be one of several Unicode characters'
            )
        )
    ),

    (
        'optional_and_empty', 1, 'no_validation',
        pg_temp.validation_config('no_validation')
    ),
    (
        'optional_and_empty', 2, 'optional_but_empty_rejected',
        pg_temp.validation_config(
            'optional_but_empty_rejected',
            allowed_values => pg_temp.allowed_values('["present"]'::jsonb)
        )
    ),
    (
        'optional_and_empty', 3, 'optional_and_empty_allowed',
        pg_temp.validation_config(
            'optional_and_empty_allowed',
            allowed_values => pg_temp.allowed_values(
                '["present"]'::jsonb,
                allow_empty => TRUE
            )
        )
    ),
    (
        'optional_and_empty', 4, 'required_even_if_empty_allowed',
        pg_temp.validation_config(
            'required_even_if_empty_allowed',
            allowed_values => pg_temp.allowed_values(
                '["present"]'::jsonb,
                allow_empty => TRUE
            ),
            required => TRUE
        )
    ),

    (
        'real_world_contacts', 1, 'email_like',
        pg_temp.validation_config(
            'email_like',
            limits => pg_temp.character_limits(5, 120, 100),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(
                    3, 6, start_position => 0, regex_pattern => '[A-Za-z0-9@._+\-]'
                )),
                'Simplified email character whitelist'
            ),
            external_validation_enabled => TRUE,
            required => TRUE
        )
    ),
    (
        'real_world_contacts', 2, 'phone_number',
        pg_temp.validation_config(
            'phone_number',
            limits => pg_temp.character_limits(12, 12),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 2, start_position => 0)),
                'Twelve raw digits'
            ),
            mask => pg_temp.display_mask('+### ### ### ###'),
            required => TRUE
        )
    ),
    (
        'real_world_contacts', 3, 'preferred_channel',
        pg_temp.validation_config(
            'preferred_channel',
            allowed_values => pg_temp.allowed_values(
                '["email", "phone", "sms", "none"]'::jsonb,
                case_insensitive => TRUE
            ),
            required => TRUE
        )
    ),
    (
        'real_world_contacts', 4, 'contact_note',
        pg_temp.validation_config(
            'contact_note',
            limits => pg_temp.character_limits(0, 500, 400)
        )
    ),

    (
        'identifiers', 1, 'slovak_ico',
        pg_temp.validation_config(
            'slovak_ico',
            limits => pg_temp.character_limits(8, 8),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 2, start_position => 0)),
                'Eight numeric characters'
            ),
            external_validation_enabled => TRUE,
            required => TRUE
        )
    ),
    (
        'identifiers', 2, 'postal_code',
        pg_temp.validation_config(
            'postal_code',
            limits => pg_temp.character_limits(5, 5),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 2, start_position => 0)),
                'Five raw digits'
            ),
            mask => pg_temp.display_mask('### ##')
        )
    ),
    (
        'identifiers', 3, 'country_code',
        pg_temp.validation_config(
            'country_code',
            limits => pg_temp.character_limits(2, 2),
            allowed_values => pg_temp.allowed_values(
                '["SK", "CZ", "AT", "DE", "PL", "HU"]'::jsonb,
                case_insensitive => TRUE
            ),
            required => TRUE
        )
    ),
    (
        'identifiers', 4, 'client_reference',
        pg_temp.validation_config(
            'client_reference',
            limits => pg_temp.character_limits(6, 20, 16),
            pattern => pg_temp.pattern_rules(
                jsonb_build_array(pg_temp.pattern_rule(3, 3, start_position => 0)),
                'Alphanumeric client reference'
            ),
            external_validation_enabled => TRUE
        )
    );

WITH profile AS (
    SELECT id
    FROM schemas
    WHERE name = 'validation_test_profile_0'
),
table_metadata AS (
    SELECT
        table_name,
        jsonb_agg(
            jsonb_build_object(
                'name', display_name,
                'field_type', field_type
            )
            ORDER BY ordinal
        ) AS columns
    FROM validation_fixture_fields
    GROUP BY table_name
)
INSERT INTO table_definitions (schema_id, table_name, columns, indexes)
SELECT
    profile.id,
    table_metadata.table_name,
    table_metadata.columns,
    '[]'::jsonb
FROM profile
CROSS JOIN table_metadata;

INSERT INTO table_definition_columns (
    table_definition_id,
    ordinal,
    physical_name,
    display_name,
    field_type
)
SELECT
    table_definitions.id,
    validation_fixture_fields.ordinal,
    validation_fixture_fields.ordinal::TEXT,
    validation_fixture_fields.display_name,
    validation_fixture_fields.field_type
FROM validation_fixture_fields
JOIN schemas
    ON schemas.name = 'validation_test_profile_0'
JOIN table_definitions
    ON table_definitions.schema_id = schemas.id
    AND table_definitions.table_name = validation_fixture_fields.table_name;

INSERT INTO table_validation_rules (
    table_def_id,
    data_key,
    config,
    locked
)
SELECT
    table_definitions.id,
    validation_fixture_fields.ordinal::TEXT,
    jsonb_set(
        validation_fixture_fields.config,
        '{data_key}',
        to_jsonb(validation_fixture_fields.ordinal::TEXT)
    ),
    (validation_fixture_fields.config ->> 'locked')::BOOLEAN
FROM validation_fixture_fields
JOIN schemas
    ON schemas.name = 'validation_test_profile_0'
JOIN table_definitions
    ON table_definitions.schema_id = schemas.id
    AND table_definitions.table_name = validation_fixture_fields.table_name;

INSERT INTO table_definition_links (
    source_table_id,
    linked_table_id,
    is_required
)
SELECT
    child.id,
    adresar.id,
    TRUE
FROM schemas
JOIN table_definitions AS adresar
    ON adresar.schema_id = schemas.id
    AND adresar.table_name = 'adresar'
JOIN table_definitions AS child
    ON child.schema_id = schemas.id
    AND child.table_name <> 'adresar'
WHERE schemas.name = 'validation_test_profile_0';

DO $$
DECLARE
    table_record RECORD;
    user_columns TEXT;
BEGIN
    FOR table_record IN
        SELECT DISTINCT table_name
        FROM validation_fixture_fields
        ORDER BY table_name
    LOOP
        SELECT string_agg(
            format('%I TEXT', ordinal::TEXT),
            E',\n    '
            ORDER BY ordinal
        )
        INTO user_columns
        FROM validation_fixture_fields
        WHERE table_name = table_record.table_name;

        IF table_record.table_name = 'adresar' THEN
            EXECUTE format(
                'CREATE TABLE %I.%I (
                    id BIGSERIAL PRIMARY KEY,
                    deleted BOOLEAN NOT NULL DEFAULT FALSE,
                    %s,
                    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
                )',
                'validation_test_profile_0',
                table_record.table_name,
                user_columns
            );
        ELSE
            EXECUTE format(
                'CREATE TABLE %I.%I (
                    id BIGSERIAL PRIMARY KEY,
                    deleted BOOLEAN NOT NULL DEFAULT FALSE,
                    adresar_id BIGINT NOT NULL REFERENCES %I.%I(id),
                    %s,
                    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
                )',
                'validation_test_profile_0',
                table_record.table_name,
                'validation_test_profile_0',
                'adresar',
                user_columns
            );

            EXECUTE format(
                'CREATE INDEX %I ON %I.%I (adresar_id)',
                'idx_' || table_record.table_name || '_adresar_fk',
                'validation_test_profile_0',
                table_record.table_name
            );
        END IF;
    END LOOP;
END
$$;

INSERT INTO "validation_test_profile_0"."adresar" (
    "1",
    "2",
    "3",
    "4"
)
VALUES (
    'Validation Test Adresar',
    '12345678',
    'validation@example.test',
    '421900123456'
);

COMMIT;
