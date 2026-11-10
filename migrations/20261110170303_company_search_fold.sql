-- Company names as the company field searches them: lowercase, without accents, and with only
-- letters, digits and single spaces, so "zilina sro" finds "Žilina, s.r.o.". Registry and manual
-- company tables keep this as a generated column; search folds the typed text with it too, so
-- both sides always fold the same way.
CREATE FUNCTION company_search_fold(text) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
RETURN btrim(regexp_replace(
    regexp_replace(
        translate(lower($1), 'áäàâãåčćçďéěëèêíìîïĺľłňńñóôöőòõŕřšśťúůüűùûýÿžźż', 'aaaaaacccdeeeeeiiiilllnnnoooooorrsstuuuuuuyyzzz'),
        '[^[:alnum:][:space:]]', '', 'g'
    ),
    '[[:space:]]+', ' ', 'g'
));
