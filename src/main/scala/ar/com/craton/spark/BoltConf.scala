// SPDX-License-Identifier: Apache-2.0
package ar.com.craton.spark

import org.apache.spark.SparkConf
import org.apache.spark.sql.internal.SQLConf

/**
 * Configuration keys, defaults and typed accessors for the Craton Bolt Spark plugin.
 *
 * Session settings are read per query from the session `SQLConf` (which also holds
 * every `--conf spark.*` value). Executor settings are fixed when the executor starts
 * and are read from its `SparkConf`. Every value is trimmed and validated once here.
 */
object BoltConf {

  val ENABLED_KEY = "spark.craton.bolt.enabled"
  val ALLOW_HYBRID_KEY = "spark.craton.bolt.allowHybrid"
  val TARGET_BATCH_ROWS_KEY = "spark.craton.bolt.targetBatchRows"
  val VRAM_FRACTION_KEY = "spark.craton.bolt.vram.fraction"
  val VRAM_LIMIT_BYTES_KEY = "spark.craton.bolt.vram.limitBytes"
  val PTX_CACHE_ENABLED_KEY = "spark.craton.bolt.ptxCache.enabled"
  val PTX_CACHE_DIR_KEY = "spark.craton.bolt.ptxCache.dir"
  val FALLBACK_LOG_KEY = "spark.craton.bolt.fallback.log"

  val DefaultTargetBatchRows = 4194304

  // Session settings.

  def isEnabled(conf: SQLConf): Boolean = bool(session(conf, ENABLED_KEY), ENABLED_KEY, default = true)
  def isEnabled(conf: SparkConf): Boolean = bool(conf.getOption(ENABLED_KEY), ENABLED_KEY, default = true)

  def allowHybrid(conf: SQLConf): Boolean = bool(session(conf, ALLOW_HYBRID_KEY), ALLOW_HYBRID_KEY, default = true)
  def allowHybrid(conf: SparkConf): Boolean = bool(conf.getOption(ALLOW_HYBRID_KEY), ALLOW_HYBRID_KEY, default = true)

  def targetBatchRows(conf: SQLConf): Int = {
    val v = parse(session(conf, TARGET_BATCH_ROWS_KEY), TARGET_BATCH_ROWS_KEY, DefaultTargetBatchRows, "an integer")(_.toInt)
    require(v > 0, s"$TARGET_BATCH_ROWS_KEY must be positive, got $v")
    v
  }

  def fallbackLog(conf: SQLConf): Boolean = bool(session(conf, FALLBACK_LOG_KEY), FALLBACK_LOG_KEY, default = true)

  // Executor startup settings.

  def vramFraction(conf: SparkConf): Double = {
    val v = parse(conf.getOption(VRAM_FRACTION_KEY), VRAM_FRACTION_KEY, 0.65, "a floating-point number")(_.toDouble)
    require(!v.isNaN && v > 0.0 && v <= 1.0, s"$VRAM_FRACTION_KEY must be in (0.0, 1.0], got $v")
    v
  }

  def vramLimitBytes(conf: SparkConf): Long = {
    val v = parse(conf.getOption(VRAM_LIMIT_BYTES_KEY), VRAM_LIMIT_BYTES_KEY, 0L, "a long integer")(_.toLong)
    require(v >= 0L, s"$VRAM_LIMIT_BYTES_KEY must be non-negative, got $v")
    v
  }

  def ptxCacheEnabled(conf: SparkConf): Boolean =
    bool(conf.getOption(PTX_CACHE_ENABLED_KEY), PTX_CACHE_ENABLED_KEY, default = true)

  def ptxCacheDir(conf: SparkConf): String = conf.getOption(PTX_CACHE_DIR_KEY).map(_.trim).getOrElse("")

  private def session(conf: SQLConf, key: String): Option[String] = Option(conf.getConfString(key, null))

  private def bool(raw: Option[String], key: String, default: Boolean): Boolean =
    parse(raw, key, default, "a boolean")(_.toBoolean)

  private def parse[T](raw: Option[String], key: String, default: T, kind: String)(read: String => T): T =
    raw.map(_.trim).filter(_.nonEmpty) match {
      case None => default
      case Some(v) =>
        try read(v)
        catch { case e: IllegalArgumentException => throw new IllegalArgumentException(s"$key must be $kind, got '$v'", e) }
    }
}
