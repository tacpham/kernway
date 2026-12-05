-- joy-pos on the simulated cloud: its control DB, and a user that may create
-- one database per shop (joy_pos_<slug>) and SchemaSync's scratch databases.
CREATE DATABASE IF NOT EXISTS joy_pos_master;
CREATE USER IF NOT EXISTS 'joypos'@'%' IDENTIFIED BY 'joypos-sim';
GRANT ALL PRIVILEGES ON `joy\_pos\_%`.* TO 'joypos'@'%';
FLUSH PRIVILEGES;
