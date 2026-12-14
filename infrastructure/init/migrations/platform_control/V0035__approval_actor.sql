-- La identidad del escritor es una condición de la operación. Un CHECK que lee
-- session_user vuelve a evaluar aprobaciones históricas bajo el rol de restore.
CREATE FUNCTION ml_control.validate_approval_actor() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF NEW.actor IS DISTINCT FROM session_user OR TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Autor de aprobación inválido o modificación de aprobación'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER approval_actor_check BEFORE INSERT OR UPDATE ON ml_control.approval
FOR EACH ROW EXECUTE FUNCTION ml_control.validate_approval_actor();
ALTER TABLE ml_control.approval DROP CONSTRAINT approval_actor_check;
