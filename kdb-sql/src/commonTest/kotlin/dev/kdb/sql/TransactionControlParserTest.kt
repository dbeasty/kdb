package dev.kdb.sql

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue

class TransactionControlParserTest {
  private val parser = defaultSqlParser()

  @Test
  fun beginAndStartTransaction() {
    assertIs<SqlStatement.BeginTransaction>(parser.parse("BEGIN"))
    assertIs<SqlStatement.BeginTransaction>(parser.parse("BEGIN WORK"))
    assertIs<SqlStatement.BeginTransaction>(parser.parse("START TRANSACTION"))
  }

  @Test
  fun commitAndRollback() {
    assertIs<SqlStatement.Commit>(parser.parse("COMMIT"))
    assertIs<SqlStatement.Commit>(parser.parse("COMMIT WORK"))
    assertIs<SqlStatement.Rollback>(parser.parse("ROLLBACK"))
    assertIs<SqlStatement.Rollback>(parser.parse("ROLLBACK WORK"))
  }

  @Test
  fun setAutoCommit() {
    for (sql in listOf("SET AUTOCOMMIT = ON", "set autocommit=on", "SET AUTOCOMMIT TO TRUE", "SET AUTOCOMMIT 1")) {
      assertEquals(SqlStatement.SetAutoCommit(true), parser.parse(sql), sql)
    }
    for (sql in listOf("SET AUTOCOMMIT = OFF", "SET AUTOCOMMIT FALSE", "SET AUTOCOMMIT = 0")) {
      assertEquals(SqlStatement.SetAutoCommit(false), parser.parse(sql), sql)
    }
    assertTrue(isTransactionControlStatement(parser.parse("SET AUTOCOMMIT = ON")))
    for (bad in listOf("SET", "SET AUTOCOMMIT", "SET AUTOCOMMIT = MAYBE", "SET search_path = x")) {
      assertFailsWith<Exception>(bad) { parser.parse(bad) }
    }
  }
}
