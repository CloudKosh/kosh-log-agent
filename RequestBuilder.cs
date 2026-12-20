using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http.Headers;
using System.Text;

namespace DockerLogStoreAgent;

public delegate HttpRequestMessage BuilderDelegate(HttpRequestMessage msg);

public class RequestBuilder
{

    public static RequestBuilder New(HttpClient client, string? url = null)
    {
        return new RequestBuilder(client,(_) => new HttpRequestMessage(HttpMethod.Get, url ?? "https://localhost"));
    }

    private HttpClient client;
    protected BuilderDelegate Handler;

    private RequestBuilder(HttpClient client, BuilderDelegate handler)
    {
        if(client == null)
        {
            throw new ArgumentNullException(nameof(client));
        }
        if (handler == null)
        {
            throw new ArgumentNullException(nameof(handler));
        }
        this.client = client;
        this.Handler = handler;
    }

    public RequestBuilder Clone()
    {
        return new RequestBuilder(client, this.Handler);
    }

    public HttpRequestMessage Build()
    {
        var m = Handler(new HttpRequestMessage());
        if (m.Content is FormContent fc)
        {
            m.Content = new FormUrlEncodedContent(fc.Values);
        }
        return m;
    }
    public async Task<HttpResponseMessage> Response(bool ensureSuccess = true)
    {
        var request = this.Build();
        var response = await this.client.SendAsync(request);
        if (ensureSuccess && !response.IsSuccessStatusCode)
        {
            throw new Exception(response.StatusCode + "\n" + await response.Content.ReadAsStringAsync());
        }
        return response;
    }

    public async Task<string> ResponseAsText(bool ensureSuccess = true)
    {
        var request = this.Build();
        // Console.WriteLine($"{request.Method}: {request.RequestUri}");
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
        var r = await this.ResponseAsText(ensureSuccess);
        try
        {
            return System.Text.Json.JsonSerializer.Deserialize<T>(r);
        }
        catch (Exception ex)
        {
            throw new Exception($"Failed to parse {r}", ex);
        }
    }
    protected RequestBuilder Append(BuilderDelegate fx)
    {
        return new RequestBuilder(this.client, (r) => fx(this.Handler(r)));
    }

    public RequestBuilder Query(string name, string value, bool encode = true)
    {
        return Append( @this => {
            var url = @this.RequestUri!.ToString();
            if (encode)
            {
                value = value.EscapeUriComponent();
            }
            if (url.IndexOf('?') == -1)
            {
                url += $"?{name.EscapeUriComponent()}={value}";
            }
            else
            {
                url += $"&{name.EscapeUriComponent()}={value}";
            }
            @this.RequestUri = new Uri(url, UriKind.RelativeOrAbsolute);
            return @this;
        });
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
        return Append( @this =>
        {
            value ??= "";
            if (encode && value.Length > 0)
            {
                value = Uri.EscapeDataString(value).Replace("%20", "+");
            }
            var url = @this.RequestUri!.OriginalString
                .Replace($"{{{name}}}", value);
            @this.RequestUri = new Uri(url, UriKind.RelativeOrAbsolute);
            return @this;
        });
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
            @this.Headers.TryAddWithoutValidation(name, value);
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