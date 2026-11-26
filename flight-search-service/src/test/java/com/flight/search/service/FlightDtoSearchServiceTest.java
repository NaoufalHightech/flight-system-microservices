package com.flight.search.service;

import com.flight.search.infra.IntegrationTestSupport;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class FlightDtoSearchServiceTest extends IntegrationTestSupport {
    @Autowired
    private FlightSearchService flightSearchService;


    @Test
    void findPath_ShouldReturnCorrectPath() {
        List<String> path = flightSearchService.shortestPath("CDG", "DSS");
        assertNotNull(path);
        assertFalse(path.isEmpty());
        assertEquals("[CDG, CMN, DSS]", path.toString());
    }

    @Test
    void findPath_ShouldReturnRoutesFromLyon() {
        assertEquals(List.of("LYS", "RBA"), flightSearchService.shortestPath("LYS", "RBA"));
        assertEquals(List.of("LYS", "BCN"), flightSearchService.shortestPath("LYS", "BCN"));
    }

}