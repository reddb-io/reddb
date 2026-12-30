using System;
using System.Security.Cryptography;
using System.Text;
namespace Reddb.Redwire;
public static class Scram
{
    public const int DefaultIter = 16_384;
    public const int MinIter = 4096;
    public static string NewClientNonce()
    {
        Span<byte> buf = stackalloc byte[24];
        RandomNumberGenerator.Fill(buf);
        return Convert.ToBase64String(buf);
    }
    public static string ClientFirst(string username, string clientNonce)
    {
        return "n,,n=" + SaslPrep(username) + ",r=" + clientNonce;
    }
    public static string ClientFirstBare(string clientFirst)
    {
        if (!clientFirst.StartsWith("n,,", StringComparison.Ordinal))
        {
            throw new RedDBException.ProtocolError(
                "client-first must start with 'n,,' (no channel binding)");
        }
        return clientFirst.Substring(3);
    }
    public sealed class ServerFirst
    {
        public string CombinedNonce { get; }
        public byte[] Salt { get; }
        public int Iter { get; }
        public string Raw { get; }
        public ServerFirst(string combinedNonce, byte[] salt, int iter, string raw)
        {
            CombinedNonce = combinedNonce;
            Salt = salt;
            Iter = iter;
            Raw = raw;
        }
    }
    public static ServerFirst ParseServerFirst(string serverFirst, string clientNonce)
    {
        string? combined = null;
        string? saltB64 = null;
        int? iter = null;
        foreach (string part in serverFirst.Split(','))
        {
            if (part.StartsWith("r=", StringComparison.Ordinal)) combined = part.Substring(2);
            else if (part.StartsWith("s=", StringComparison.Ordinal)) saltB64 = part.Substring(2);
            else if (part.StartsWith("i=", StringComparison.Ordinal))
            {
                if (!int.TryParse(part.AsSpan(2), out int parsed))
                    throw new RedDBException.ProtocolError($"server-first iter is not an int: {part}");
                iter = parsed;
            }
        }
        if (combined is null) throw new RedDBException.ProtocolError("server-first missing r=");
        if (saltB64 is null) throw new RedDBException.ProtocolError("server-first missing s=");
        if (iter is null) throw new RedDBException.ProtocolError("server-first missing i=");
        if (!combined.StartsWith(clientNonce, StringComparison.Ordinal))
        {
            throw new RedDBException.ProtocolError(
                "server-first nonce does not start with our client nonce — replay protection");
        }
        if (iter < MinIter)
        {
            throw new RedDBException.ProtocolError(
                $"server-first iter {iter} < MIN_ITER {MinIter}");
        }
        byte[] salt;
        try
        {
            salt = Convert.FromBase64String(saltB64);
        }
        catch (FormatException)
        {
            throw new RedDBException.ProtocolError("server-first salt is not base64");
        }
        return new ServerFirst(combined, salt, iter.Value, serverFirst);
    }
    public static string ClientFinalNoProof(string combinedNonce)
    {
        return "c=biws,r=" + combinedNonce;
    }
    public static byte[] AuthMessage(string clientFirstBare, string serverFirst, string clientFinalNoProof)
    {
        return Encoding.UTF8.GetBytes(clientFirstBare + "," + serverFirst + "," + clientFinalNoProof);
    }
    public static byte[] SaltedPassword(string password, byte[] salt, int iter)
    {
        using var pbkdf2 = new Rfc2898DeriveBytes(password, salt, iter, HashAlgorithmName.SHA256);
        return pbkdf2.GetBytes(32);
    }
    public static byte[] HmacSha256(byte[] key, byte[] data)
    {
        using var hmac = new HMACSHA256(key);
        return hmac.ComputeHash(data);
    }
    public static byte[] Sha256Hash(byte[] data) => SHA256.HashData(data);
    public static byte[] Xor(byte[] a, byte[] b)
    {
        if (a.Length != b.Length)
            throw new ArgumentException($"xor length mismatch: {a.Length} vs {b.Length}");
        var output = new byte[a.Length];
        for (int i = 0; i < a.Length; i++) output[i] = (byte)(a[i] ^ b[i]);
        return output;
    }
    public static byte[] ClientProof(string password, byte[] salt, int iter, byte[] authMessage)
    {
        byte[] salted = SaltedPassword(password, salt, iter);
        byte[] clientKey = HmacSha256(salted, Encoding.UTF8.GetBytes("Client Key"));
        byte[] storedKey = Sha256Hash(clientKey);
        byte[] sig = HmacSha256(storedKey, authMessage);
        return Xor(clientKey, sig);
    }
    public static bool VerifyServerSignature(string password, byte[] salt, int iter,
        byte[] authMessage, byte[]? presentedSignature)
    {
        if (presentedSignature is null || presentedSignature.Length != 32) return false;
        byte[] salted = SaltedPassword(password, salt, iter);
        byte[] serverKey = HmacSha256(salted, Encoding.UTF8.GetBytes("Server Key"));
        byte[] expected = HmacSha256(serverKey, authMessage);
        return ConstantTimeEq(expected, presentedSignature);
    }
    public static bool ConstantTimeEq(byte[]? a, byte[]? b)
    {
        if (a is null || b is null || a.Length != b.Length) return false;
        int diff = 0;
        for (int i = 0; i < a.Length; i++) diff |= a[i] ^ b[i];
        return diff == 0;
    }
    public static string ClientFinal(string combinedNonce, byte[] proof)
    {
        return "c=biws,r=" + combinedNonce + ",p=" + Convert.ToBase64String(proof);
    }
    internal static string SaslPrep(string input)
    {
        if (input.IndexOf(',') >= 0)
            throw new ArgumentException($"SCRAM username contains illegal ',': {input}");
        if (input.IndexOf('=') >= 0)
            throw new ArgumentException($"SCRAM username contains illegal '=': {input}");
        return input;
    }
}
