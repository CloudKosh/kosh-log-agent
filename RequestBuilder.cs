using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Xml.Linq;

namespace KoshLogAgent;

public class RequestInfo
{
    public HttpMethod? Method { get; set; }
    public Uri? RequestUri { get; set; }

    public Dictionary<string, string> Headers { get; set; } = new();

    public Dictionary<string, (string value, bool encode)> Query { get; set; } = new();

    public HttpContent Content { get; set; }

    public RequestInfo Clone()
    {
        return new RequestInfo {
            Method = Method,
            RequestUri = new Uri(RequestUri.ToString()),
            Headers = new (Headers),
            Query = new (Query),
            Content = Content
        };
    }

    public HttpRequestMessage Build()
    {
        var uri = new UriBuilder(this.RequestUri);
        var request = new HttpRequestMessage(Method, uri.Uri);
        foreach(var kvp in  Headers)
        {
            request.Headers.TryAddWithoutValidation(kvp.Key, kvp.Value);
        }
        var search = uri.Query ?? "";
        foreach(var (key,q) in Query)
        {
            var (value, encode) = q;
            var prefix = search.Length > 0 ? '&' : '?';
            search += $"{prefix}{key.EscapeUriComponent()}={(encode ? value.EscapeUriComponent() : value)}";
        }
        uri.Query = search;
        request.RequestUri = uri.Uri;
        request.Content = this.Content;
        return request;
    }

}


public class RequestBuilder
{

    public static RequestBuilder New(HttpClient client, string? url = null)
    {
        return new RequestBuilder(client,new RequestInfo
        {
            Method = HttpMethod.Get,
            RequestUri = new Uri(url ?? "https://localhost")
        });
    }

    private HttpClient client;
    protected RequestInfo request;

    private RequestBuilder(HttpClient client, RequestInfo request)
    {
        if(client == null)
        {
            throw new ArgumentNullException(nameof(client));
        }
        if (request == null)
        {
            throw new ArgumentNullException(nameof(request));
        }
        this.client = client;
        this.request = request.Clone();
    }

    public RequestBuilder Clone()
    {
        return new RequestBuilder(client, this.request);
    }

    public HttpRequestMessage Build()
    {
        var m = request.Build();
        if (m.Content is FormContent fc)
        {
            m.Content = new FormUrlEncodedContent(fc.Values);
        }
        return m;
    }
    public async Task<HttpResponseMessage> Response(bool ensureSuccess = true)
    {
        var request = this.Build();
        var response = await this.client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead);
        if (ensureSuccess && !response.IsSuccessStatusCode)
        {
            throw new Exception(response.StatusCode + "\n" + await response.Content.ReadAsStringAsync());
        }
        return response;
    }

    public async Task<string> ResponseAsText(bool ensureSuccess = true, bool log = false)
    {
        var request = this.Build();
        if (log)
        {
            Console.WriteLine($"{request.Method}: {request.RequestUri}");
        }
        using var response = await this.client.SendAsync(request);
        if (!response.IsSuccessStatusCode)
        {
            if (ensureSuccess)
            {
                throw new Exception(response.StatusCode + "\n" + await response.Content.ReadAsStringAsync());
            }
            var text = await response.Content.ReadAsStringAsync();
            Console.Error.WriteLine($"{request.Method} {request.RequestUri}\n{(int)response.StatusCode}\n\n{text}");
            return text;
        }
        return await response.Content.ReadAsStringAsync();
    }

    public async Task<byte[]> ResponseAsBuffer(bool ensureSuccess = true)
    {
        var request = this.Build();
        using var response = await this.client.SendAsync(request);
        if (ensureSuccess && !response.IsSuccessStatusCode)
        {
            throw new Exception(response.StatusCode + "\n" + await response.Content.ReadAsStringAsync());
        }
        return await response.Content.ReadAsByteArrayAsync();
    }

    public async Task<T?> ResponseAs<T>(bool ensureSuccess = true)
    {
        var request = this.Build();
        using var response = await this.client.SendAsync(request);
        if (ensureSuccess && !response.IsSuccessStatusCode)
        {
            throw new Exception(response.StatusCode + "\n" + await response.Content.ReadAsStringAsync());
        }
        var r = await response.Content.ReadAsStringAsync();
        try
        {
            return System.Text.Json.JsonSerializer.Deserialize<T>(r);
        }
        catch (Exception ex)
        {
            throw new Exception($"{request.RequestUri}\nFailed to parse {r}", ex);
        }
    }

    public RequestBuilder Query(string name, string value, bool encode = true)
    {
        var c = request.Clone();
        c.Query[name] = (value, encode);
        return new RequestBuilder(client, c);
    }

    public RequestBuilder Query(string name, long value)
    {
        return Query(name, value.ToString(), false);
    }

    public RequestBuilder Query(string name, int value)
    {
        return Query(name, value.ToString(), false);
    }

    public RequestBuilder Query(string name, bool value)
    {
        return Query(name, value ? "true" : "false", false);
    }


    public RequestBuilder Query(string name, double value)
    {
        return Query(name, value.ToString());
    }

    public RequestBuilder Query(string name, decimal value)
    {
        return Query(name, value.ToString());
    }

    public RequestBuilder Path(string name, string? value, bool encode = false)
    {
        var r = request.Clone();
        value ??= "";
        if (encode && value.Length > 0)
        {
            value = Uri.EscapeDataString(value).Replace("%20", "+");
        }
        var url = r.RequestUri!.OriginalString
            .Replace($"{{{name}}}", value);
        r.RequestUri = new Uri(url, UriKind.RelativeOrAbsolute);
        return new RequestBuilder(client, r);
    }

    private RequestBuilder Append(Func<RequestInfo, RequestInfo> factory)
    {
        var r = this.request.Clone();
        r = factory(r);
        return new RequestBuilder(client, r);
    }

    public RequestBuilder Get(string? url = null) => Append( (@this) =>
    {
        @this.Method = HttpMethod.Get;
        @this.RequestUri = @this.RequestUri.UpdatePath(url);
        return @this;
    });


    public RequestBuilder Post(string? url = null) => Append( (@this) => {
        @this.Method = HttpMethod.Post;
        @this.RequestUri = @this.RequestUri.UpdatePath(url);
        return @this;
    });

    public RequestBuilder Put(string? url = null) => Append( (@this) => {
        @this.Method = HttpMethod.Put;
        @this.RequestUri = @this.RequestUri.UpdatePath(url);
        return @this;
    });

    public RequestBuilder Patch(string? url = null) => Append( (@this) => {
        @this.Method = new HttpMethod("PATCH");
        @this.RequestUri = @this.RequestUri.UpdatePath(url);
        return @this;
    });

    public RequestBuilder Delete(string? url = null) => Append( (@this) => {
        @this.Method = HttpMethod.Delete;
        @this.RequestUri = @this.RequestUri.UpdatePath(url);
        return @this;
    });


    public RequestBuilder Body<T>(T body, System.Text.Json.JsonSerializerOptions? options = null, string contentType = "application/json")
    {
        return Append(@this => {
            if (@this.Content != null)
            {
                throw new ArgumentException($"Body is already set");
            }
            @this.Content = new StringContent(
                System.Text.Json.JsonSerializer.Serialize(body, options),
                System.Text.Encoding.UTF8, contentType);
            return @this;
        });
    }

    public RequestBuilder Content(HttpContent content)
    {
        return Append(@this =>
        {
            @this.Content = content;
            return @this;
        });
    }

    public RequestBuilder Header(string name, string value)
    {
        return Append(@this => {
            @this.Headers[name] = value;
            return @this;
        });
    }

    public RequestBuilder Form(string name, string value, bool encode = true)
    {
        return Append( @this =>
        {
            if (@this.Content is not FormContent fc)
            {
                @this.Content = fc = new FormContent();
            }
            fc.Add(name, value, encode);
            return @this;
        });
    }

    public RequestBuilder Form(string name, long value)
    {
        return Form(name, value.ToString(), false);
    }

    public RequestBuilder Form(string name, int value)
    {
        return Form(name, value.ToString(), false);
    }
    public RequestBuilder Form(string name, bool value)
    {
        return Form(name, value ? "true" : "false", false);
    }

    public RequestBuilder Form(string name, double value)
    {
        return Form(name, value.ToString());
    }
    public RequestBuilder Form(string name, decimal value)
    {
        return Form(name, value.ToString());
    }

    public RequestBuilder Multipart(string name, string value)
    {
        return Append( @this =>
        {
            if (@this.Content is not MultipartFormDataContent mfd)
            {
                @this.Content = mfd = new MultipartFormDataContent();
            }
            mfd.Add(new StringContent(value), name);
            return @this;
        });
    }

    public RequestBuilder MultipartFile(
        string name,
        string fileContent,
        string fileName = "file.dat",
        string? contentType = null)
    {
        return Append( @this =>
        {
            if (@this.Content is not MultipartFormDataContent mfd)
            {
                @this.Content = mfd = new MultipartFormDataContent();
            }
            mfd.Add(new StringContent(fileContent).WithContentType(contentType), name, fileName);
            return @this;
        });
    }

    public RequestBuilder MultipartFile(
        string name,
        byte[] fileContent,
        string fileName = "file.dat",
        string? contentType = null)
    {
        return Append( @this =>
        {
            if (@this.Content is not MultipartFormDataContent mfd)
            {
                @this.Content = mfd = new MultipartFormDataContent();
            }
            mfd.Add(new ByteArrayContent(fileContent).WithContentType(contentType), name, fileName);
            return @this;
        });
    }

    public RequestBuilder MultipartFile(
        string name,
        Stream fileContent,
        string fileName = "file.dat",
        string? contentType = null)
    {
        return Append( @this =>
        {
            if (@this.Content is not MultipartFormDataContent mfd)
            {
                @this.Content = mfd = new MultipartFormDataContent();
            }
            mfd.Add(new StreamContent(fileContent).WithContentType(contentType), name, fileName);
            return @this;
        });
    }

    public RequestBuilder MultipartFile(string name, HttpContent fileContent,
        string fileName = "file.dat")
    {
        return Append( @this =>
        {
            if (@this.Content is not MultipartFormDataContent mfd)
            {
                @this.Content = mfd = new MultipartFormDataContent();
            }
            mfd.Add(fileContent, name, fileName);
            return @this;
        });
    }

}

internal static class UrlExtensions
{
    public static string EscapeUriComponent(this string value)
    {
        if (string.IsNullOrEmpty(value))
        {
            return string.Empty;
        }
        return Uri.EscapeDataString(value).Replace("%20", "+");
    }
}

public static class HttpExtensions
{
    internal static T WithContentType<T>(this T content, string? contentType)
        where T : HttpContent
    {
        if (contentType != null)
        {
            content.Headers.ContentType = System.Net.Http.Headers.MediaTypeHeaderValue.Parse(contentType);
        }
        return content;
    }
}

public class FormContent : HttpContent
{
    private List<KeyValuePair<string, string>> values
        = new List<KeyValuePair<string, string>>();

    public IEnumerable<KeyValuePair<string, string>> Values => values;

    public FormContent()
    {
        Headers.ContentType = new MediaTypeHeaderValue("application/x-www-form-urlencoded");
    }

    //private byte[]? data;
    //private byte[] content => data ??= EncodeValues();

    //private byte[] EncodeValues()
    //{
    //    var ms = new MemoryStream();
    //    var sw = new StreamWriter(ms, System.Text.Encoding.UTF8);
    //    bool notFirst = false;
    //    foreach(var pair in values)
    //    {
    //        if (notFirst)
    //        {
    //            sw.Write('&');
    //        }
    //        else
    //            notFirst = true;
    //        sw.Write(pair.Key);
    //        sw.Write('=');
    //        sw.Write(pair.Value);
    //    }
    //    sw.Flush();
    //    ms.Seek(0, SeekOrigin.Begin);
    //    return ms.ToArray();
    //}

    protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context)
    {
        //var c = content;
        //return stream.WriteAsync(c, 0, c.Length);
        throw new NotImplementedException();
    }

    protected override bool TryComputeLength(out long length)
    {
        //length = content.LongLength;
        //return true;
        throw new NotImplementedException();
    }

    public void Add(string name, string value, bool encode = true)
    {
        name = name.EscapeUriComponent();
        if (encode)
        {
            value = value.EscapeUriComponent();
        }
        this.values.Add(new KeyValuePair<string, string>(name, value));
    }
}