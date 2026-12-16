package com.factoring.commons.revocacion;

import java.io.IOException;
import java.util.Locale;
import java.util.Set;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Filtro de revocación para la cadena de Spring Security de cada servicio, DESPUÉS de su filtro JWT. Cada servicio
 * sigue validando el token con su código (firma, vencimiento, tipo); este filtro solo aplica el corte, con lo que el
 * filtro JWT dejó en la petición:
 *
 * <ul>
 *   <li>{@value RevocacionConstantes#ATRIBUTO_IAT}: {@code iat} en segundos ({@link Long}). Solo para tokens de
 *       usuario; sin él la petición pasa sin revisar (tokens de servicio, onboarding, anónimos).</li>
 *   <li>{@value RevocacionConstantes#ATRIBUTO_UID}: {@code uid} ({@link Long}); sin él el token de usuario se rechaza
 *       (J-18: los tokens anteriores a S-12 no valen).</li>
 * </ul>
 *
 * <p>No se registra como bean (Spring Boot lo montaría delante de Spring Security): el servicio lo agrega con
 * {@code http.addFilterAfter(new RevocacionSesionFilter(revocacion, writer), SuFiltroJwt.class)}. El servicio que
 * prefiera llamar a {@link RevocacionSesiones#verificar} desde su propio filtro puede hacerlo.</p>
 */
@Slf4j
public class RevocacionSesionFilter extends OncePerRequestFilter {

    private static final Set<String> LECTURAS = Set.of("GET", "HEAD", "OPTIONS", "TRACE");

    private final RevocacionSesiones revocacion;
    private final RevocacionResponseWriter writer;

    /**
     * @param revocacion componente de revocación del servicio
     * @param writer     escribe el cuerpo del 401 o del 503
     */
    public RevocacionSesionFilter(final RevocacionSesiones revocacion, final RevocacionResponseWriter writer) {
        this.revocacion = revocacion;
        this.writer = writer;
    }

    @Override
    protected void doFilterInternal(final HttpServletRequest request, final HttpServletResponse response,
            final FilterChain filterChain) throws ServletException, IOException {
        final Object iat = request.getAttribute(RevocacionConstantes.ATRIBUTO_IAT);
        if (!(iat instanceof Number segundos)) {
            filterChain.doFilter(request, response);
            return;
        }
        Long uid = null;
        if (request.getAttribute(RevocacionConstantes.ATRIBUTO_UID) instanceof Number numero) {
            uid = numero.longValue();
        }
        final boolean escritura = !LECTURAS.contains(request.getMethod().toUpperCase(Locale.ROOT));
        final ResultadoRevocacion resultado = revocacion.verificar(uid, segundos.longValue(), escritura);
        if (resultado.permite()) {
            filterChain.doFilter(request, response);
            return;
        }
        HttpStatus estado = HttpStatus.UNAUTHORIZED;
        if (resultado == ResultadoRevocacion.SIN_SINCRONIZAR) {
            estado = HttpStatus.SERVICE_UNAVAILABLE;
        }
        log.info("[REVOCACION] {} {} rechazada: {}", request.getMethod(), request.getRequestURI(), resultado);
        response.setStatus(estado.value());
        writer.escribir(request, response, resultado);
    }
}
