CREATE ROLE pgderive_fixture LOGIN PASSWORD 'local_fixture';
CREATE DATABASE pgderive_fixture;
REVOKE CONNECT ON DATABASE pgderive_control FROM PUBLIC;
GRANT CONNECT ON DATABASE pgderive_fixture TO pgderive_fixture;
