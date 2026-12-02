CREATE TABLE demo_budget (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK(singleton),
    accepted INTEGER NOT NULL DEFAULT 0 CHECK(accepted >= 0)
);
INSERT INTO demo_budget(singleton) VALUES(TRUE);
