using System.IO.Compression;
using System.Xml.Linq;

namespace ResponseEngine.Dataset;

/// <summary>
/// Đọc giá trị ô của file .xlsx/.xlsm (OpenXML) không cần thư viện ngoài và không chạy macro.
/// Trả về theo sheet: danh sách dòng, mỗi dòng là mảng giá trị text (null = ô trống).
/// </summary>
public static class XlsxReader
{
    private static readonly XNamespace M = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
    private static readonly XNamespace R = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
    private static readonly XNamespace Pr = "http://schemas.openxmlformats.org/package/2006/relationships";

    public static Dictionary<string, List<string?[]>> Read(string path, IReadOnlySet<string>? onlySheets = null)
    {
        using var zip = ZipFile.OpenRead(path);

        XDocument Load(string name)
        {
            var entry = zip.GetEntry(name) ?? throw new InvalidDataException($"File Excel thiếu phần {name}");
            using var s = entry.Open();
            return XDocument.Load(s);
        }

        var shared = zip.GetEntry("xl/sharedStrings.xml") is null
            ? []
            : Load("xl/sharedStrings.xml").Root!.Elements(M + "si").Select(TextOf).ToList();

        var rels = Load("xl/_rels/workbook.xml.rels").Root!.Elements(Pr + "Relationship")
            .ToDictionary(r => (string)r.Attribute("Id")!, r => (string)r.Attribute("Target")!);

        var result = new Dictionary<string, List<string?[]>>();
        foreach (var sheet in Load("xl/workbook.xml").Root!.Element(M + "sheets")!.Elements(M + "sheet"))
        {
            var name = (string)sheet.Attribute("name")!;
            if (onlySheets is not null && !onlySheets.Contains(name)) continue;

            var target = rels[(string)sheet.Attribute(R + "id")!];
            var entryName = target.StartsWith('/') ? target.TrimStart('/') : "xl/" + target;
            var rows = new List<string?[]>();
            foreach (var row in Load(entryName).Root!.Element(M + "sheetData")!.Elements(M + "row"))
            {
                var cells = new List<string?>();
                foreach (var c in row.Elements(M + "c"))
                {
                    var r = (string?)c.Attribute("r");
                    var idx = r is null ? cells.Count : ColumnIndex(r);
                    while (cells.Count <= idx) cells.Add(null);
                    var v = c.Element(M + "v")?.Value;
                    cells[idx] = (string?)c.Attribute("t") switch
                    {
                        "s" => v is null ? null : shared[int.Parse(v)],
                        "inlineStr" => c.Element(M + "is") is { } isEl ? TextOf(isEl) : null,
                        _ => v,
                    };
                }
                rows.Add([.. cells]);
            }
            result[name] = rows;
        }
        return result;
    }

    /// <summary>Ghép các đoạn text, bỏ phần phiên âm (rPh).</summary>
    private static string TextOf(XElement si) =>
        string.Concat(si.Descendants(M + "t").Where(t => t.Parent?.Name != M + "rPh").Select(t => t.Value));

    internal static int ColumnIndex(string cellRef)
    {
        var n = 0;
        foreach (var ch in cellRef)
        {
            if (ch is < 'A' or > 'Z') break;
            n = n * 26 + (ch - 'A' + 1);
        }
        return n - 1;
    }
}
