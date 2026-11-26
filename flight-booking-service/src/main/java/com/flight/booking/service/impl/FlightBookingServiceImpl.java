package com.flight.booking.service.impl;

// Jackson pour la sérialisation JSON du payload Outbox
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
// DTO de réservation pour les échanges API
import com.flight.booking.dto.BookingDto;
// DTO de réponse du service de vol
import com.flight.booking.dto.FlightResponse;
// DTO de réponse du service utilisateur
import com.flight.booking.dto.UserResponse;
// Entité Outbox pour le pattern Outbox
import com.flight.booking.entity.Outbox;
// Exception personnalisée pour les erreurs d'API
import com.flight.booking.exceptions.BookingApiException;
// Mapstruct pour mapper les entités vers les DTOs
import com.flight.booking.mappers.FlightBookingMapper;
// Repository JPA pour les réservations
import com.flight.booking.repo.FlightBookingRepo;
// Repository JPA pour les entrées Outbox
import com.flight.booking.repo.OutboxRepo;
// Interface du service de réservation
import com.flight.booking.service.FlightBookingService;
// Client Feign pour appeler le service utilisateur
import com.flight.booking.user.UserClient;
// Injection automatique des dépendances finales via Lombok
import lombok.RequiredArgsConstructor;
// Logger SLF4J via Lombok
import lombok.extern.slf4j.Slf4j;
// Injection de propriétés Spring via annotation
import org.springframework.beans.factory.annotation.Value;
// Méthode HTTP GET pour les appels REST
import org.springframework.http.HttpMethod;
// En-tête de réponse HTTP avec corps typé
import org.springframework.http.ResponseEntity;
// Annotation Spring pour marquer un service
import org.springframework.stereotype.Service;
// Template de transaction pour les opérations atomiques
import org.springframework.transaction.support.TransactionTemplate;
// Client REST pour les appels HTTP synchrones
import org.springframework.web.client.RestTemplate;
// Annotation pour la méthode de nettoyage à la destruction du bean
import jakarta.annotation.PreDestroy;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;

import static java.util.Objects.nonNull;

// Implémentation du service de réservation de vol
@Service
@Slf4j
@RequiredArgsConstructor
public class FlightBookingServiceImpl implements FlightBookingService {
    // Statut initial des événements Outbox en attente d'envoi
    public static final String PENDING = "PENDING";
    // Type d'événement pour les réservations initiées
    public static final String BOOKING_INITIATED = "BOOKING_INITIATED";
    // Nom du topic Kafka pour les notifications email
    public static final String BOOKING_EMAIL_NOTIFY = "booking.email.notify";

    // Formatteur de date/heure pour les timestamps dans le payload
    private static final DateTimeFormatter DATE_TIME_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    // Client Feign injecté pour appeler le service utilisateur
    private final UserClient userClient;
    // Repository Outbox pour persister les événements
    private final OutboxRepo outboxRepo;
    // RestTemplate pour appeler le service de vol
    private final RestTemplate restTemplate;
    // ObjectMapper Jackson pour sérialiser le payload JSON
    private final ObjectMapper objectMapper;
    // Repository JPA pour les réservations
    private final FlightBookingRepo flightBookingRepo;
    // Mapstruct pour convertir les entités vers les DTOs
    private final FlightBookingMapper flightBookingMapper;
    // Template de transaction pour les opérations atomiques
    private final TransactionTemplate transactionTemplate;

    // Pool de threads virtuels pour les appels asynchrones
    private final ExecutorService executorService =
            Executors.newVirtualThreadPerTaskExecutor();

    // URL du service de vol injectée depuis application.yml
    @Value("${app.flight-service.url}")
    private String flightServiceUrl;

    /**
     * Récupère toutes les réservations
     * @return liste de DTOs de réservation
     */
    @Override
    public List<BookingDto> getBookings() {
        // Charge toutes les réservations et les mappe en DTOs
        return flightBookingRepo.findAll()
                .stream().map(flightBookingMapper::convertToBookingDto)
                .toList();
    }

    /**
     * Récupère une réservation par son identifiant
     * @param bookingId identifiant de la réservation
     * @return DTO de réservation trouvé
     * @throws BookingApiException si la réservation n'existe pas
     */
    @Override
    public BookingDto getBookingById(Integer bookingId) {
        // Recherche par ID et mappe en DTO, ou lance une exception
        return flightBookingRepo.findById(bookingId)
                .map(flightBookingMapper::convertToBookingDto)
                .orElseThrow(() -> new BookingApiException("Réservation non trouvée"));
    }

    /**
     * Crée une nouvelle réservation de manière asynchrone
     * Valide l'utilisateur et le vol, puis réserve et notifie
     * @param bookingDto DTO contenant les données de réservation
     * @return CompletableFuture contenant la réservation créée
     */
    @Override
    public CompletableFuture<BookingDto> createBooking(BookingDto bookingDto) {
        // Valide l'ID utilisateur de manière asynchrone
        var userDetails = isUserIdValid(bookingDto.userId());
        // Valide l'ID vol de manière asynchrone
        var flightDetails = isFlightIdValid(bookingDto.flightId());

        // Combine les deux validations asynchrones
        return userDetails.thenCombine(flightDetails,
                (userResponse, flightResponse) -> {
                        // Vérifie que les deux réponses sont valides
                        if (!(isValidUserResponse(userResponse) && isValidFlightResponse(flightResponse))) {
                            throw new BookingApiException("ID utilisateur ou vol invalide");
                        }
                        // Procède à la réservation et notification
                        return bookAndNotify(bookingDto);
                })
                // Gère les exceptions asynchrones
                .exceptionally(ex -> {
                    // Ré-lance les exceptions BookingApiException telles quelles
                    if (ex instanceof BookingApiException) {
                        throw (BookingApiException) ex;
                    }
                    // Log et enveloppe les autres exceptions
                    log.error("Erreur lors de la réservation du vol", ex);
                    throw new BookingApiException("Erreur lors de la sauvegarde des détails du vol %s"
                            .formatted(ex.getMessage()));
                });
    }

    /**
     * Réserve le vol et crée l'événement Outbox dans la même transaction
     * L'eventUuid est généré atomiquement dans la transaction pour garantir la stabilité
     * @param bookingDto DTO contenant les données de réservation
     * @return DTO de réservation créée
     */
    private BookingDto bookAndNotify(BookingDto bookingDto) {
        // Exécute la réservation et la création de l'Outbox dans une transaction atomique
        return transactionTemplate.execute(ax -> {
            // Mappe le DTO vers l'entité Booking
            var bookingEntity = flightBookingMapper.convertToBookingEntity(bookingDto);
            // Persiste la réservation dans la base de données
            var savedBooking = flightBookingRepo.save(bookingEntity);
            // Mappe l'entité sauvegardée vers le DTO de retour
            var booking = flightBookingMapper.convertToBookingDto(savedBooking);

            // Génère l'eventUuid stable dans la transaction pour l'idempotence
            String eventUuid = UUID.randomUUID().toString();
            // Log de l'eventUuid généré
            log.info("EventUuid généré dans la transaction: {}", eventUuid);

            try {
                // Sérialise les données de réservation en JSON pour le payload Outbox
                String payload = objectMapper.writeValueAsString(
                        Map.of("bookingId", booking.bookingId(),
                                "userId", booking.userId(),
                                "flightId", booking.flightId(),
                                "bookingTime", LocalDateTime.now().format(DATE_TIME_FORMATTER))
                );

                // Crée et persiste l'entrée Outbox avec l'eventUuid dans la même transaction
                outboxRepo.save(
                        Outbox.builder()
                                .type(BOOKING_INITIATED)
                                .payload(payload)
                                .status(PENDING)
                                .topic(BOOKING_EMAIL_NOTIFY)
                                .eventUuid(eventUuid)
                                .build()
                );
                // Log de la persistance de l'Outbox
                log.info("Outbox persistée avec eventUuid: {} dans la transaction", eventUuid);
            } catch (JsonProcessingException e) {
                // En cas d'erreur de sérialisation, lance une exception qui rollback la transaction
                throw new BookingApiException("Erreur lors de la conversion de la réservation en JSON %s"
                        .formatted(e.getMessage()));
            }
            // Retourne le DTO de réservation créée
            return booking;
        });
    }

    /**
     * Vérifie si la réponse du service de vol est valide
     * @param flightResponse réponse HTTP du service de vol
     * @return true si la réponse est non nulle et a un statut 2xx
     */
    private static boolean isValidFlightResponse(ResponseEntity<FlightResponse> flightResponse) {
        return nonNull(flightResponse) && flightResponse.getStatusCode().is2xxSuccessful();
    }

    /**
     * Vérifie si la réponse du service utilisateur est valide
     * @param userResponse réponse HTTP du service utilisateur
     * @return true si la réponse est non nulle et a un statut 2xx
     */
    private static boolean isValidUserResponse(ResponseEntity<UserResponse> userResponse) {
        return nonNull(userResponse) && userResponse.getStatusCode().is2xxSuccessful();
    }

    /**
     * Valide l'ID utilisateur de manière asynchrone via le client Feign
     * @param userId identifiant de l'utilisateur à valider
     * @return CompletableFuture contenant la réponse utilisateur
     */
    private CompletableFuture<ResponseEntity<UserResponse>> isUserIdValid(Integer userId) {
        // Appelle le client Feign dans un thread virtuel
        return CompletableFuture.supplyAsync(() ->
                ResponseEntity.ok(userClient.getUser(userId))
         , executorService);
    }

    /**
     * Valide l'ID vol de manière asynchrone via le service de vol REST
     * @param flightId identifiant du vol à valider
     * @return CompletableFuture contenant la réponse du vol
     */
    private CompletableFuture<ResponseEntity<FlightResponse>> isFlightIdValid(Integer flightId) {
        // Appelle le service de vol via REST dans un thread virtuel
        return CompletableFuture.supplyAsync(() ->
                    restTemplate.exchange(flightServiceUrl + "/" + flightId, HttpMethod.GET,
                            null, FlightResponse.class)
                , executorService);
    }

    /**
     * Met à jour une réservation (non implémenté)
     * @param bookingDto DTO contenant les données de mise à jour
     * @return null pour l'instant
     */
    @Override
    public BookingDto updateBooking(BookingDto bookingDto) {
        return null;
    }

    /**
     * Arrête proprement le pool de threads virtuels à la destruction du bean
     * Attend 60 secondes avant de forcer l'arrêt
     */
    @PreDestroy
    public void shutdown() {
        // Demande l'arrêt gracieux du pool de threads
        executorService.shutdown();
        try {
            // Attend jusqu'à 60 secondes que les threads se terminent
            if (!executorService.awaitTermination(60, TimeUnit.SECONDS)) {
                // Force l'arrêt immédiat si le délai est dépassé
                executorService.shutdownNow();
            }
        } catch (InterruptedException e) {
            // Force l'arrêt en cas d'interruption
            executorService.shutdownNow();
            // Restaure le flag d'interruption du thread courant
            Thread.currentThread().interrupt();
        }
    }
}
