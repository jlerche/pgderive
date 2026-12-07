"""Generate owned TLS fixture certificates and retain OpenSSL diagnostics."""
import subprocess


def certificates(output, hostname='localhost', *, ip_address=False):
    def run(arguments):
        with (output/'certificate-generation.log').open('a') as log:
            subprocess.run(['openssl', *arguments], check=True, stdout=log, stderr=log)

    if ip_address:
        authority_names = ('Pgderive test CA', 'Untrusted test CA')
        subject, san = 'Owned S3 fixture', f'IP:{hostname}'
    else:
        authority_names = ('ca', 'wrong-ca')
        subject, san = hostname, f'DNS:{hostname}'
    for label, common_name in zip(('ca', 'wrong-ca'), authority_names, strict=True):
        run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1', '-subj', f'/CN={common_name}',
             '-keyout', str(output/f'{label}.key'), '-out', str(output/f'{label}.pem')])
    run(['req', '-new', '-newkey', 'rsa:2048', '-nodes', '-subj', f'/CN={subject}',
         '-keyout', str(output/'server.key'), '-out', str(output/'server.csr')])
    extensions = output/'extensions.txt'
    extensions.write_text(f'subjectAltName={san}\nextendedKeyUsage=serverAuth\n')
    run(['x509', '-req', '-in', str(output/'server.csr'), '-CA', str(output/'ca.pem'),
         '-CAkey', str(output/'ca.key'), '-CAcreateserial', '-days', '1',
         '-extfile', str(extensions), '-out', str(output/'server.pem')])
    for key in output.glob('*.key'):
        key.chmod(0o600)
