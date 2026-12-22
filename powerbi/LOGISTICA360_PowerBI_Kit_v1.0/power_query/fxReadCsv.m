(FileName as text, ColumnTypes as list) as table =>
let
 Source = Csv.Document(File.Contents(pDataFolder & "\" & FileName),
  [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),
 Headers = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),
 Nulls = Table.ReplaceValue(Headers, "", null, Replacer.ReplaceValue, Table.ColumnNames(Headers)),
 Typed = Table.TransformColumnTypes(Nulls, ColumnTypes, "en-US")
in Typed
