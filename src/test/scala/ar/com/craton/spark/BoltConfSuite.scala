// SPDX-License-Identifier: Apache-2.0
package ar.com.craton.spark

import org.apache.spark.SparkConf
import org.apache.spark.sql.internal.SQLConf
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class BoltConfSuite extends AnyFunSuite with Matchers {

  test("values are trimmed, defaulted and validated the same way for SQLConf and SparkConf") {
    val sql = new SQLConf
    BoltConf.isEnabled(sql) shouldBe true
    BoltConf.targetBatchRows(sql) shouldBe BoltConf.DefaultTargetBatchRows
    sql.setConfString(BoltConf.ENABLED_KEY, " false ")
    sql.setConfString(BoltConf.TARGET_BATCH_ROWS_KEY, " 1000")
    BoltConf.isEnabled(sql) shouldBe false
    BoltConf.targetBatchRows(sql) shouldBe 1000

    val spark = new SparkConf(false).set(BoltConf.ENABLED_KEY, " FALSE").set(BoltConf.VRAM_FRACTION_KEY, "0.5 ")
    BoltConf.isEnabled(spark) shouldBe false
    BoltConf.vramFraction(spark) shouldBe 0.5
  }

  test("invalid values name the key") {
    val sql = new SQLConf
    sql.setConfString(BoltConf.TARGET_BATCH_ROWS_KEY, "lots")
    the[IllegalArgumentException] thrownBy BoltConf.targetBatchRows(sql) should have message
      s"${BoltConf.TARGET_BATCH_ROWS_KEY} must be an integer, got 'lots'"
    sql.setConfString(BoltConf.TARGET_BATCH_ROWS_KEY, "0")
    an[IllegalArgumentException] should be thrownBy BoltConf.targetBatchRows(sql)
    an[IllegalArgumentException] should be thrownBy
      BoltConf.vramFraction(new SparkConf(false).set(BoltConf.VRAM_FRACTION_KEY, "1.5"))
  }
}
