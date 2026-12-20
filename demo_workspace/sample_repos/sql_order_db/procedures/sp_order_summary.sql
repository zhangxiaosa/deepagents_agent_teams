CREATE OR REPLACE PROCEDURE sp_order_summary(p_user_id IN VARCHAR2)
IS
BEGIN
    -- Demo legacy Oracle-style stored procedure.
    SELECT COUNT(*), SUM(amount)
      FROM orders
     WHERE user_id = p_user_id;
END;
/
