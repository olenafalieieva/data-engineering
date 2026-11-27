package org.replog.dto

final case class AppendResponse(success: Boolean, messageId: Option[Int], confirmations: Int, error: Option[String])

object AppendResponse {
  def success(messageId: Int, confirmations: Int): AppendResponse =
    AppendResponse(success = true, Some(messageId), confirmations, None)

  def failure(error: String): AppendResponse =
    AppendResponse(success = false, None, 0, Some(error))

  // Written by hand so a missing messageId or error is null, not an upickle Option array
  def toJson(response: AppendResponse): String = ujson.write(ujson.Obj(
    "success" -> ujson.Bool(response.success),
    "messageId" -> response.messageId.fold[ujson.Value](ujson.Null)(id => ujson.Num(id)),
    "confirmations" -> ujson.Num(response.confirmations),
    "error" -> response.error.fold[ujson.Value](ujson.Null)(message => ujson.Str(message))
  ))
}
