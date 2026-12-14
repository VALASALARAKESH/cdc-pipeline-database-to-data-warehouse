-- Disposable MySQL demo only. Do not execute on production.
CREATE DATABASE IF NOT EXISTS ecommerce;
USE ecommerce;
CREATE TABLE users(user_id BIGINT PRIMARY KEY, city VARCHAR(100) NOT NULL);
CREATE TABLE orders(order_id BIGINT PRIMARY KEY, user_id BIGINT NOT NULL,
 amount DECIMAL(18,2) NOT NULL, FOREIGN KEY(user_id) REFERENCES users(user_id));
START TRANSACTION;
INSERT INTO users VALUES (101,'Hyderabad');
INSERT INTO orders VALUES (501,101,49.95);
COMMIT;
UPDATE users SET city='Pune' WHERE user_id=101;
DELETE FROM orders WHERE order_id=501;
